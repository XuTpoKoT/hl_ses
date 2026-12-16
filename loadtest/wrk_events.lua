-- POST /api/v1/events generator for wrk.
-- Usage: wrk -t4 -c20 -d5m --latency -s loadtest/wrk_events.lua http://hl-ses.local/api/v1/events
--
-- Emulates 20 devices with bounded sensor jitter (+/-1.5 around 100) and ~1%
-- injected spikes (+/-25..35), so the sliding-window z-score detector sees
-- anomalies without statistical false positives from normal values.

local devices = {}
for i = 0, 19 do
  devices[#devices + 1] = string.format("sensor-%02d", i)
end

local counter = 0

function init(args)
  math.randomseed(os.time())
end

function request()
  counter = counter + 1
  local device = devices[(counter % #devices) + 1]
  local value = 100.0 + (math.random() - 0.5) * 3.0
  if math.random() < 0.01 then
    if math.random() < 0.5 then
      value = value - (25.0 + math.random() * 10.0)
    else
      value = value + (25.0 + math.random() * 10.0)
    end
  end
  wrk.body = string.format('{"device_id":"%s","value":%.3f}', device, value)
  wrk.headers["Content-Type"] = "application/json"
  return wrk.format("POST", "/api/v1/events")
end
