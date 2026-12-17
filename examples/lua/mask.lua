function before_write(row, target_schema)
  if row:kind() ~= "delete" and row:get("email") ~= nil then
    row:set("email", "masked@example.invalid")
  end
  return row
end
