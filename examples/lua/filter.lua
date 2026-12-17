-- 仅适用于保留历史行的归档库，过滤更新不会自动删除目标已有记录。
function before_filter(row, schema)
  return row:kind() == "delete" or row:get("deleted") ~= "1"
end
