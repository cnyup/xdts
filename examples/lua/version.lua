-- version 是非空数值列，BIGINT 与 DECIMAL 均按字符串比较。
function conflict_resolver(src_row, dst_row, schema)
  if decimal.compare(src_row:get("version"), dst_row:get("version")) > 0 then
    return "overwrite"
  end
  return "ignore"
end
