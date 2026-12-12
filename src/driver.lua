--[[
  UniFi Protect Camera - Control4 DriverWorks camera driver

  Video:     RTSP / RTSPS streams shared by UniFi Protect (High / Medium / Low),
             fetched (and created if missing) through the Protect Integration API.
  Snapshots: either
             - Controller Relay: a small HTTP server on the Control4 controller that
               fetches the JPEG from the Protect Integration API with the API key
               and serves it to Navigators (no camera-side changes needed), or
             - Camera Direct: http://<camera-ip>/snap.jpeg with "Anonymous Snapshot"
               turned on for the camera in Protect.

  Navigators get full URLs through the camera proxy's dynamic URL API
  (GET_STREAM_URLS / GET_SNAPSHOT_URLS). The legacy query-string commands are
  answered too, for Composer's Camera Test screen and older clients.
--]]

DRIVER_VERSION = "1.0.2"
CAMERA_BINDING = 5001
RELAY_ID = "unifi_snap_relay"

local API_BASE = "/proxy/protect/integration/v1"
local SNAPSHOT_CACHE_MS = 2000     -- reuse a fetched JPEG for this long
local CLIENT_TIMEOUT_MS = 15000    -- close relay sockets the client leaves open
local STREAM_REFRESH_MS = 6 * 60 * 60 * 1000

local gCameraMap = {}      -- label -> camera id
local gStreams = {}        -- quality -> raw rtsps url from Protect
local gRelay = { port = nil, online = false, clients = {}, pending = {}, fetching = false,
                 cacheBody = nil, cacheTime = 0 }
local gTimers = {}
local gInitDone = false

---------------------------------------------------------------------------
-- Helpers
---------------------------------------------------------------------------

local function nowMs()
  return os.time() * 1000
end

local function dbg(msg)
  if Properties["Debug Mode"] == "On" then
    print("[UniFi Cam] " .. tostring(msg))
  end
end

local function log(msg)
  print("[UniFi Cam] " .. tostring(msg))
  C4:ErrorLog("[UniFi Cam] " .. tostring(msg))
end

local function trim(s)
  return (tostring(s or ""):gsub("^%s+", ""):gsub("%s+$", ""))
end

local function setStatus(s)
  C4:UpdateProperty("Driver Status", s)
  dbg("Status: " .. s)
end

local function xmlEsc(s)
  return C4:XmlEscapeString(tostring(s or ""))
end

local function consoleIp() return trim(Properties["Protect Console IP"]) end
local function apiKey() return trim(Properties["API Key"]) end
local function cameraId() return trim(PersistData.CameraId or "") end

local function apiConfigured()
  return consoleIp() ~= "" and apiKey() ~= ""
end

local function decodeJson(body)
  local ok, res = pcall(C4.JsonDecode, C4, body or "")
  if ok then return res end
  return nil
end

-- Generic Protect Integration API call. cb(ok, code, body)
local function protectRequest(method, path, body, cb)
  if not apiConfigured() then
    cb(false, 0, "Console IP or API key not set")
    return
  end
  local url = "https://" .. consoleIp() .. API_BASE .. path
  local headers = { ["X-API-KEY"] = apiKey(), ["Accept"] = "application/json" }
  dbg(method .. " " .. url)

  local t = C4:url()
    :SetOptions({
      fail_on_error = false,
      timeout = 15,
      connect_timeout = 5,
      ssl_verify_peer = false,   -- consoles use a self-signed certificate
      ssl_verify_host = false,
    })
    :OnDone(function(transfer, responses, errCode, errMsg)
      if errCode ~= 0 then
        cb(false, 0, tostring(errMsg or ("error " .. tostring(errCode))))
        return
      end
      local r = responses[#responses] or {}
      local code = tonumber(r.code) or 0
      cb(code >= 200 and code < 300, code, r.body or "")
    end)

  if method == "POST" then
    headers["Content-Type"] = "application/json"
    t:Post(url, body or "{}", headers)
  else
    t:Get(url, headers)
  end
end

---------------------------------------------------------------------------
-- Relay snapshot server
---------------------------------------------------------------------------

local function relayToken()
  if not PersistData.RelayToken or PersistData.RelayToken == "" then
    math.randomseed(os.time() + (C4:GetDeviceID() or 0))
    local t = {}
    for i = 1, 16 do t[i] = string.format("%x", math.random(0, 15)) end
    PersistData.RelayToken = table.concat(t)
  end
  return PersistData.RelayToken
end

local function relayPort()
  local p = tonumber(Properties["Relay Port (0 = Auto)"]) or 0
  if p > 0 then return p end
  return 18000 + ((C4:GetDeviceID() or 0) % 1000)
end

local function relayPath()
  return "snap/" .. relayToken() .. ".jpg"
end

local function relayUrl()
  local host = C4:GetControllerNetworkAddress() or "127.0.0.1"
  return "http://" .. host .. ":" .. tostring(gRelay.port or relayPort()) .. "/" .. relayPath()
end

local function snapshotMode()
  if Properties["Snapshot Source"] == "Camera Direct (Anonymous Snapshot)" then
    return "direct"
  end
  return "relay"
end

local function stopRelay()
  if gRelay.port then
    pcall(C4.DestroyServer, C4, gRelay.port)
    dbg("Relay stopped on port " .. tostring(gRelay.port))
  end
  gRelay.port = nil
  gRelay.online = false
  gRelay.clients = {}
  gRelay.pending = {}
end

local function startRelay()
  stopRelay()
  if snapshotMode() ~= "relay" then
    C4:UpdateProperty("Relay Snapshot URL", "(not used: Camera Direct mode)")
    return
  end
  local port = relayPort()
  local ok, err = C4:CreateServer(port, "", false, RELAY_ID)
  if ok == false then
    log("Could not start snapshot relay on port " .. port .. ": " .. tostring(err))
    setStatus("Relay port " .. port .. " unavailable - set Relay Port")
    C4:UpdateProperty("Relay Snapshot URL", "")
    return
  end
  gRelay.port = port
  C4:UpdateProperty("Relay Snapshot URL", relayUrl())
  dbg("Relay listening on port " .. port)
end

local function closeClient(handle)
  if gRelay.clients[handle] then
    local c = gRelay.clients[handle]
    if c.timer then c.timer:Cancel() end
    gRelay.clients[handle] = nil
  end
  pcall(C4.ServerCloseClient, C4, handle)
end

local function sendHttp(handle, code, reason, ctype, body)
  body = body or ""
  local hdr = "HTTP/1.1 " .. code .. " " .. reason .. "\r\n" ..
    "Content-Type: " .. ctype .. "\r\n" ..
    "Content-Length: " .. #body .. "\r\n" ..
    "Cache-Control: no-cache, no-store, must-revalidate\r\n" ..
    "Pragma: no-cache\r\n" ..
    "Connection: close\r\n\r\n"
  C4:ServerSend(handle, hdr .. body)
  -- The client closes once it has Content-Length bytes; the client timer
  -- closes the socket if it doesn't.
end

local function flushPending(ok, body, errText)
  local list = gRelay.pending
  gRelay.pending = {}
  for _, h in ipairs(list) do
    if gRelay.clients[h] then
      if ok then
        sendHttp(h, 200, "OK", "image/jpeg", body)
      else
        sendHttp(h, 503, "Service Unavailable", "text/plain", errText or "snapshot unavailable")
      end
    end
  end
end

local function fetchSnapshot()
  if gRelay.fetching then return end
  if cameraId() == "" then
    flushPending(false, nil, "no camera selected")
    return
  end
  gRelay.fetching = true
  local hq = (Properties["Snapshot Quality"] == "High") and "true" or "false"
  local url = "https://" .. consoleIp() .. API_BASE .. "/cameras/" .. cameraId() ..
    "/snapshot?highQuality=" .. hq

  C4:url()
    :SetOptions({ fail_on_error = false, timeout = 10, connect_timeout = 5,
                  ssl_verify_peer = false, ssl_verify_host = false })
    :OnDone(function(transfer, responses, errCode, errMsg)
      gRelay.fetching = false
      local r = responses and responses[#responses] or {}
      local code = tonumber(r.code) or 0
      if errCode == 0 and code == 200 and r.body and #r.body > 0 then
        gRelay.cacheBody = r.body
        gRelay.cacheTime = nowMs()
        flushPending(true, r.body)
      else
        local why = (errCode ~= 0) and tostring(errMsg) or ("HTTP " .. code)
        dbg("Snapshot fetch failed: " .. why)
        if code == 401 or code == 403 then setStatus("API key rejected (" .. code .. ")") end
        flushPending(false, nil, "snapshot fetch failed: " .. why)
      end
    end)
    :Get(url, { ["X-API-KEY"] = apiKey(), ["Accept"] = "image/jpeg" })
end

local function handleRelayRequest(handle, request)
  local method, path = request:match("^(%u+)%s+(%S+)")
  if not method then
    sendHttp(handle, 400, "Bad Request", "text/plain", "bad request")
    return
  end
  local cleanPath = path:gsub("%?.*$", "")
  dbg("Relay " .. method .. " " .. cleanPath)

  if cleanPath ~= "/" .. relayPath() then
    sendHttp(handle, 404, "Not Found", "text/plain", "not found")
    return
  end
  if method ~= "GET" and method ~= "HEAD" then
    sendHttp(handle, 405, "Method Not Allowed", "text/plain", "method not allowed")
    return
  end
  if not apiConfigured() then
    sendHttp(handle, 503, "Service Unavailable", "text/plain", "driver not configured")
    return
  end

  if gRelay.cacheBody and (nowMs() - gRelay.cacheTime) < SNAPSHOT_CACHE_MS then
    sendHttp(handle, 200, "OK", "image/jpeg", gRelay.cacheBody)
    return
  end
  table.insert(gRelay.pending, handle)
  fetchSnapshot()
end

function OnServerStatusChanged(port, status, identifier)
  if identifier ~= nil and identifier ~= RELAY_ID then return end
  gRelay.online = (status == "ONLINE")
  dbg("Relay server " .. tostring(port) .. " " .. tostring(status))
end

function OnServerConnectionStatusChanged(handle, port, status)
  if port ~= gRelay.port then return end
  if status == "ONLINE" then
    local c = { buf = "", answered = false }
    c.timer = C4:SetTimer(CLIENT_TIMEOUT_MS, function() closeClient(handle) end)
    gRelay.clients[handle] = c
  else
    if gRelay.clients[handle] and gRelay.clients[handle].timer then
      gRelay.clients[handle].timer:Cancel()
    end
    gRelay.clients[handle] = nil
  end
end

function OnServerDataIn(handle, data, clientAddress, clientPort)
  local c = gRelay.clients[handle]
  if not c then
    c = { buf = "", answered = false }
    c.timer = C4:SetTimer(CLIENT_TIMEOUT_MS, function() closeClient(handle) end)
    gRelay.clients[handle] = c
  end
  if c.answered then return end
  c.buf = c.buf .. (data or "")
  if #c.buf > 8192 then
    c.answered = true
    sendHttp(handle, 431, "Request Header Fields Too Large", "text/plain", "too large")
    return
  end
  if c.buf:find("\r\n\r\n", 1, true) or c.buf:find("\n\n", 1, true) then
    c.answered = true
    handleRelayRequest(handle, c.buf)
  end
end

---------------------------------------------------------------------------
-- Stream URLs
---------------------------------------------------------------------------

-- Turn the rtsps://host:7441/TOKEN?enableSrtp link Protect returns into the
-- form chosen in "Video Transport", always pointed at the configured console IP.
local function convertStream(raw)
  if type(raw) ~= "string" or raw == "" then return nil end
  local token = raw:match("^rtsps?://[^/]+/([^%?]+)")
  if not token then return raw end
  if Properties["Video Transport"] == "RTSPS (7441)" then
    return "rtsps://" .. consoleIp() .. ":7441/" .. token .. "?enableSrtp"
  end
  return "rtsp://" .. consoleIp() .. ":7447/" .. token
end

local function streamUrl(quality)
  return convertStream(gStreams[quality])
end

local function publishStreamProps()
  C4:UpdateProperty("Stream URL High", streamUrl("high") or "")
  C4:UpdateProperty("Stream URL Medium", streamUrl("medium") or "")
  C4:UpdateProperty("Stream URL Low", streamUrl("low") or "")
end

local function notifyUrlsChanged()
  C4:SendToProxy(CAMERA_BINDING, "DYNAMIC_URLS_CHANGED", {}, "NOTIFY")
end

local function applyStreamJson(body)
  local t = decodeJson(body)
  if type(t) ~= "table" then return false end
  local changed = false
  for _, q in ipairs({ "high", "medium", "low" }) do
    local v = t[q]
    if type(v) == "string" and v ~= "" and gStreams[q] ~= v then
      gStreams[q] = v
      changed = true
    end
  end
  return changed
end

local function missingQualities()
  local m = {}
  for _, q in ipairs({ "high", "medium", "low" }) do
    if not gStreams[q] then table.insert(m, q) end
  end
  return m
end

function RefreshStreams()
  if cameraId() == "" then
    setStatus("Select a camera")
    return
  end
  local path = "/cameras/" .. cameraId() .. "/rtsps-stream"
  protectRequest("GET", path, nil, function(ok, code, body)
    local changed = false
    if ok then changed = applyStreamJson(body) else dbg("GET streams: " .. code .. " " .. tostring(body)) end

    local missing = missingQualities()
    if #missing == 0 then
      publishStreamProps()
      if changed then notifyUrlsChanged() end
      setStatus("Online")
      return
    end

    -- Ask Protect to share the streams that aren't shared yet.
    local req = C4:JsonEncode({ qualities = missing })
    protectRequest("POST", path, req, function(ok2, code2, body2)
      if ok2 then
        if applyStreamJson(body2) then changed = true end
      else
        dbg("POST streams: " .. code2 .. " " .. tostring(body2))
      end
      publishStreamProps()
      if changed then notifyUrlsChanged() end
      if gStreams.high or gStreams.medium or gStreams.low then
        setStatus("Online")
      elseif code2 == 401 or code2 == 403 or code == 401 or code == 403 then
        setStatus("API key rejected")
      else
        setStatus("No RTSP streams available (HTTP " .. tostring(code2) .. ")")
      end
    end)
  end)
end

---------------------------------------------------------------------------
-- Camera discovery
---------------------------------------------------------------------------

local function currentLabel()
  for label, id in pairs(gCameraMap) do
    if id == cameraId() then return label end
  end
  return ""
end

function RefreshCameras()
  if not apiConfigured() then
    setStatus("Enter Protect Console IP and API Key")
    return
  end
  setStatus("Loading cameras...")
  protectRequest("GET", "/cameras", nil, function(ok, code, body)
    if not ok then
      if code == 401 or code == 403 then
        setStatus("API key rejected (" .. code .. ")")
      else
        setStatus("Cannot reach Protect (" .. tostring(code ~= 0 and code or body) .. ")")
      end
      return
    end
    local list = decodeJson(body)
    if type(list) ~= "table" then
      setStatus("Unexpected camera list from Protect")
      return
    end
    gCameraMap = {}
    local labels, seen = {}, {}
    for _, cam in ipairs(list) do
      if type(cam) == "table" and type(cam.id) == "string" then
        local name = type(cam.name) == "string" and cam.name or cam.id
        name = name:gsub(",%s*", " ")
        local label = name
        if seen[label] then label = name .. " (" .. string.sub(cam.id, -6) .. ")" end
        seen[label] = true
        gCameraMap[label] = cam.id
        table.insert(labels, label)
      end
    end
    table.sort(labels)
    PersistData.CameraMap = gCameraMap
    C4:UpdatePropertyList("Camera", table.concat(labels, ","), currentLabel())
    if cameraId() == "" then
      setStatus(#labels .. " camera(s) found - select one")
    else
      setStatus("Online")
      RefreshStreams()
    end
  end)
end

local function selectCamera(label)
  local id = gCameraMap[label]
  if not id then return end
  if id ~= cameraId() then
    PersistData.CameraId = id
    gStreams = {}
    gRelay.cacheBody = nil
    publishStreamProps()
  end
  C4:UpdateProperty("Camera ID", id)
  RefreshStreams()
  notifyUrlsChanged()
end

---------------------------------------------------------------------------
-- Snapshot URL
---------------------------------------------------------------------------

local function snapshotUrl()
  if snapshotMode() == "direct" then
    local ip = trim(Properties["Camera IP (Direct Snapshot)"])
    if ip == "" then return nil end
    return "http://" .. ip .. "/snap.jpeg"
  end
  if not gRelay.port then return nil end
  return relayUrl()
end

function TestSnapshot()
  local url = snapshotUrl()
  if not url then
    log("Test Snapshot: no snapshot URL configured")
    return
  end
  log("Test Snapshot: fetching " .. url)
  C4:url()
    :SetOptions({ fail_on_error = false, timeout = 10, connect_timeout = 5 })
    :OnDone(function(transfer, responses, errCode, errMsg)
      local r = responses and responses[#responses] or {}
      if errCode == 0 and tonumber(r.code) == 200 then
        log("Test Snapshot OK: " .. #(r.body or "") .. " bytes")
      else
        log("Test Snapshot FAILED: " .. tostring(errCode ~= 0 and errMsg or ("HTTP " .. tostring(r.code))))
      end
    end)
    :Get(url, {})
end

---------------------------------------------------------------------------
-- Camera proxy
---------------------------------------------------------------------------

local function upperKeys(t)
  local o = {}
  for k, v in pairs(t or {}) do o[string.upper(tostring(k))] = v end
  return o
end

local function getStreamUrlsXml(tParams)
  local p = upperKeys(tParams)
  local manual = trim(Properties["Manual Stream URL"])
  local out = { "<streams>" }

  if manual ~= "" then
    table.insert(out, '<stream url="' .. xmlEsc(manual) .. '" codec="h264"/>')
  else
    local width = tonumber((tostring(p.RESOLUTION or "")):match("^(%d+)")) or 0
    local order = { "high", "medium", "low" }
    if width > 0 and width <= 960 then order = { "low", "medium", "high" } end
    for _, q in ipairs(order) do
      local u = streamUrl(q)
      if u then table.insert(out, '<stream url="' .. xmlEsc(u) .. '" codec="h264"/>') end
    end
  end
  table.insert(out, "</streams>")
  return table.concat(out)
end

local function getSnapshotUrlsXml()
  local u = snapshotUrl()
  if not u then return "<snapshots></snapshots>" end
  return '<snapshots><snapshot url="' .. xmlEsc(u) .. '"/></snapshots>'
end

local function rtspQueryString()
  local u = trim(Properties["Manual Stream URL"])
  if u == "" then u = streamUrl("high") or streamUrl("medium") or streamUrl("low") or "" end
  return u:match("^rtsps?://[^/]+/(.*)$") or ""
end

local function handleCameraRequest(strCommand, tParams)
  if strCommand == "GET_STREAM_URLS" then
    return getStreamUrlsXml(tParams)

  elseif strCommand == "GET_SNAPSHOT_URLS" then
    return getSnapshotUrlsXml()

  elseif strCommand == "GET_SNAPSHOT_QUERY_STRING" then
    -- Relative to the camera proxy's Address / HTTP Port (legacy clients).
    local q = (snapshotMode() == "direct") and "snap.jpeg" or relayPath()
    return "<snapshot_query_string>" .. xmlEsc(q) .. "</snapshot_query_string>"

  elseif strCommand == "GET_RTSP_H264_QUERY_STRING" or strCommand == "GET_RTSP_H264_QUERY" then
    return "<rtsp_h264_query_string>" .. xmlEsc(rtspQueryString()) .. "</rtsp_h264_query_string>"

  elseif strCommand == "GET_MJPEG_QUERY_STRING" or strCommand == "GET_MJPEG_QUERY" then
    return "<mjpeg_query_string></mjpeg_query_string>"
  end
  return nil
end

local function safeCameraRequest(source, strCommand, tParams)
  dbg(source .. ": " .. tostring(strCommand))
  local ok, res = pcall(handleCameraRequest, strCommand, tParams or {})
  if not ok then
    log(source .. " " .. tostring(strCommand) .. " failed: " .. tostring(res))
    return ""
  end
  if res then dbg(source .. " reply: " .. res) end
  return res
end

-- Navigators (touchscreens, app, OSD) ask for URLs through UIRequest.
function UIRequest(strCommand, tParams)
  return safeCameraRequest("UIRequest", strCommand, tParams) or ""
end

-- Composer's Camera Test and the proxy itself may ask through the proxy binding.
function ReceivedFromProxy(idBinding, strCommand, tParams)
  if idBinding ~= CAMERA_BINDING then return end
  return safeCameraRequest("FromProxy", strCommand, tParams)
end

-- Clients that don't use the dynamic URL API build snapshot URLs from the
-- camera proxy's Address and HTTP Port, so point those at the snapshot source.
function PushLegacyAddress()
  local host, port
  if snapshotMode() == "direct" then
    host = trim(Properties["Camera IP (Direct Snapshot)"])
    port = 80
  else
    host = C4:GetControllerNetworkAddress()
    port = gRelay.port
  end
  if not host or host == "" or not port then return end
  dbg("Proxy address -> " .. host .. ":" .. tostring(port))
  pcall(C4.SendToProxy, C4, CAMERA_BINDING, "ADDRESS_CHANGED", { ADDRESS = host }, "NOTIFY")
  pcall(C4.SendToProxy, C4, CAMERA_BINDING, "HTTP_PORT_CHANGED", { PORT = tostring(port) }, "NOTIFY")
  pcall(C4.SendToProxy, C4, CAMERA_BINDING, "AUTHENTICATION_REQUIRED_CHANGED", { REQUIRED = "False" }, "NOTIFY")
end

---------------------------------------------------------------------------
-- Composer
---------------------------------------------------------------------------

function ExecuteCommand(strCommand, tParams)
  if strCommand == "LUA_ACTION" and tParams then
    local a = tParams.ACTION
    if a == "RefreshCameras" then RefreshCameras()
    elseif a == "RefreshStreams" then RefreshStreams()
    elseif a == "TestSnapshot" then TestSnapshot()
    end
  end
end

function OnPropertyChanged(strProperty)
  if not gInitDone then return end
  local v = Properties[strProperty]
  dbg("Property changed: " .. strProperty)

  if strProperty == "Protect Console IP" or strProperty == "API Key" then
    gRelay.cacheBody = nil
    if apiConfigured() then RefreshCameras() end
    publishStreamProps()
    notifyUrlsChanged()

  elseif strProperty == "Camera" then
    selectCamera(v)

  elseif strProperty == "Snapshot Source" or strProperty == "Relay Port (0 = Auto)" then
    startRelay()
    PushLegacyAddress()
    notifyUrlsChanged()

  elseif strProperty == "Camera IP (Direct Snapshot)" then
    PushLegacyAddress()
    notifyUrlsChanged()

  elseif strProperty == "Snapshot Quality" then
    gRelay.cacheBody = nil

  elseif strProperty == "Video Transport" or strProperty == "Manual Stream URL" then
    publishStreamProps()
    notifyUrlsChanged()
  end
end

function OnDriverInit()
  C4:UpdateProperty("Driver Version", DRIVER_VERSION)
end

function OnDriverLateInit()
  C4:UpdateProperty("Driver Version", DRIVER_VERSION)
  gCameraMap = type(PersistData.CameraMap) == "table" and PersistData.CameraMap or {}
  C4:UpdateProperty("Camera ID", cameraId())
  gInitDone = true

  -- Tell the camera proxy that Navigators must ask this driver for URLs.
  pcall(C4.SendToProxy, C4, CAMERA_BINDING, "DYNAMIC_CAPABILITIES_CHANGED",
    { requires_dynamic_stream_urls = "true", requires_dynamic_snapshot_urls = "true" }, "NOTIFY")

  startRelay()
  PushLegacyAddress()

  if apiConfigured() then
    RefreshCameras()
  elseif trim(Properties["Manual Stream URL"]) ~= "" then
    setStatus("Manual stream mode")
  else
    setStatus("Enter Protect Console IP and API Key")
  end

  if gTimers.refresh then gTimers.refresh:Cancel() end
  gTimers.refresh = C4:SetTimer(STREAM_REFRESH_MS, function()
    if apiConfigured() and cameraId() ~= "" then RefreshStreams() end
  end, true)
end

function OnDriverDestroyed()
  stopRelay()
  for _, t in pairs(gTimers) do pcall(function() t:Cancel() end) end
end
