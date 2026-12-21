-- tag dạng <node>.<tên container>: thêm trường node và service (bỏ tiền tố compose, số thứ tự)
function split(tag, timestamp, record)
  local node, name = string.match(tag, "^([^.]+)%.(.+)$")
  if node == nil then
    return 0, timestamp, record
  end
  name = string.gsub(name, "^/", "")
  local service = string.gsub(string.gsub(name, "^nyc%-taxi%-cluster%-", ""), "%-%d+$", "")
  record["node"] = node
  record["service"] = service
  return 2, timestamp, record
end
