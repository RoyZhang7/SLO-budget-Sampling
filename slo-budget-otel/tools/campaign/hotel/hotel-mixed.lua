-- The mixed wrk2 load for Blueprint's Hotel Reservation frontend (the second application, 2026-11-29):
-- DeathStarBench's mixed-workload_type_1 proportions, SearchHandler 60 %, RecommendHandler 38 %, UserHandler 1 %,
-- ReservationHandler 1 %.  Parameters follow DSB's own request generator (hotelReservation/wrk2/scripts/
-- hotel-reservation/mixed-workload_type_1.lua): check-in 2015-04-09..23, check-out after it up to 04-24, lat 38.0235
-- +/- 0.2405, lon -122.095 -0.157/+0.168, require in {dis, rate, price}, users Cornell_0..500 with the password = the
-- index repeated ten times, hotels 1..80, one room.  Blueprint's HTTP server reads every argument from the query string
-- by its Go parameter name; non-string arguments are JSON-decoded (lat, lon numbers; roomNumber an integer).
-- No Hotel Reservation route calls the same service twice (the user's "repeated calls" cannot be met here; stated in
-- the report).  Seeding and thread ids as compose-post.lua / search-hotels.lua: RANDOM_SEED + thread id.
local socket = require("socket")

local thread_counter = 0
function setup(thread)
  thread_counter = thread_counter + 1
  thread:set("id", thread_counter)
end

function init(args)
  local seed_thread_id = 0
  if args and type(args) == "table" and #args > 0 then
    seed_thread_id = tonumber(args[1]) or 0
  end
  if seed_thread_id == 0 and wrk and wrk.thread then
    seed_thread_id = wrk.thread:get("id") or 0
  end
  if seed_thread_id == 0 then
    seed_thread_id = 1
    io.stderr:write("init: WARNING: fallback to thread_id=1\n")
  end
  local base_seed = tonumber(os.getenv("RANDOM_SEED"))
  if base_seed then
    math.randomseed(base_seed + seed_thread_id)
  else
    math.randomseed(socket.gettime() * 1000 + seed_thread_id)
  end
  math.random(); math.random(); math.random()
end

local function day(d)
  if d <= 9 then
    return "2015-04-0" .. tostring(d)
  end
  return "2015-04-" .. tostring(d)
end

local function dates()
  local in_date = math.random(9, 23)
  local out_date = math.random(in_date + 1, 24)
  return day(in_date), day(out_date)
end

local function coords()
  local lat = 38.0235 + (math.random(0, 481) - 240.5) / 1000.0
  local lon = -122.095 + (math.random(0, 325) - 157.0) / 1000.0
  return string.format("%.4f", lat), string.format("%.4f", lon)
end

local function user()
  local id = math.random(0, 500)
  local pass = ""
  for _ = 1, 10 do pass = pass .. tostring(id) end
  return "Cornell_" .. tostring(id), pass
end

local requires = {"dis", "rate", "price"}
-- the mix: SEARCH_PCT / RECOMMEND_PCT / USER_PCT (env, default 60 / 38 / 1; the rest reserves)
local search_pct = tonumber(os.getenv("SEARCH_PCT")) or 60
local recommend_pct = tonumber(os.getenv("RECOMMEND_PCT")) or 38
local user_pct = tonumber(os.getenv("USER_PCT")) or 1

request = function()
  local coin = math.random(1, 100)
  if coin <= search_pct then
    local in_date, out_date = dates()
    local lat, lon = coords()
    return wrk.format("GET", "/SearchHandler?inDate=" .. in_date .. "&outDate=" .. out_date .. "&lat=" .. lat .. "&lon=" .. lon, {}, nil)
  elseif coin <= search_pct + recommend_pct then
    local lat, lon = coords()
    return wrk.format("GET", "/RecommendHandler?lat=" .. lat .. "&lon=" .. lon .. "&require=" .. requires[math.random(1, 3)], {}, nil)
  elseif coin <= search_pct + recommend_pct + user_pct then
    local name, pass = user()
    return wrk.format("GET", "/UserHandler?username=" .. name .. "&password=" .. pass, {}, nil)
  else
    local in_date, out_date = dates()
    local name, pass = user()
    local hotel = tostring(math.random(1, 80))
    return wrk.format("GET", "/ReservationHandler?inDate=" .. in_date .. "&outDate=" .. out_date .. "&hotelId=" .. hotel ..
      "&customerName=" .. name .. "&username=" .. name .. "&password=" .. pass .. "&roomNumber=1", {}, nil)
  end
end

response = function(status, headers, body)
  if status < 200 or status >= 400 then
    local preview = body
    if body and #body > 500 then
      preview = body:sub(1, 500) .. "... (truncated)"
    end
    io.stderr:write(string.format("ERROR: Status %d - Body: %s\n", status, preview or "(empty)"))
  end
end
