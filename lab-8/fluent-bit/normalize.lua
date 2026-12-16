local services = {["techshop.api"] = "techshop-api", ["techshop.worker"] = "order-worker"}
local worker_levels = {order_commit_error = "ERROR", consumer_poll_error = "ERROR", order_rejected = "WARN"}
local levels = {INFO = true, WARN = true, ERROR = true}

function normalize(tag, time, record)
    local service = services[tag]
    local timestamp = record.timestamp or record.time
    local message = record.message or record.event
    local level = record.level or worker_levels[message] or "INFO"
    if level == "WARNING" then level = "WARN" end
    if not service or type(timestamp) ~= "string" or type(message) ~= "string" or not levels[level] then
        return -1, time, record
    end

    local document = {
        timestamp = timestamp, ["@timestamp"] = timestamp,
        service = service, message = message, level = level, source = "live"
    }
    for _, key in ipairs({"endpoint", "method", "trace_id", "order_id", "topic", "result"}) do
        if type(record[key]) == "string" then document[key] = record[key] end
    end
    if type(record.worker) == "string" then document.worker_id = record.worker end
    for _, key in ipairs({"status_code", "duration_ms", "partition", "offset"}) do
        if type(record[key]) == "number" then document[key] = record[key] end
    end
    return 2, time, document
end
