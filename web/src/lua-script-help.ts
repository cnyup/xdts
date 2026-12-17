/** Lua row-processing contract, verified against the engine's public methods. */
export const luaScriptHelp = {
  title: 'Lua 脚本参数与使用说明',
  introduction: '在表映射中选择脚本。源节点按下列顺序调用已定义的行处理函数，返回 false 后会跳过当前行和后续步骤。请使用源列名。DDL 不经过行处理函数。',
  hooks: [
    ['process(row)', '返回 true 保留当前行及修改，返回 false 过滤整行。删除事件被过滤后，目标行会保留。'],
    ['before_filter(row, schema)', '返回布尔值，可通过 schema.database 与 schema.table 判断当前库表。'],
    ['before_write(row, schema)', '修改字段后必须返回传入的 row 对象。不能返回布尔值或新表。此时尚未执行目标列映射。'],
    ['conflict_resolver(src, dst, schema)', '单独在目标端处理写入冲突。管道冲突策略选 LUA。返回字符串 ignore 保留目标行，overwrite 覆盖，error 报错，custom 使用修改后的完整 src 行。不要更改主键。'],
  ],
  configurationTitle: '配置参数',
  configuration: [
    ['名称（name）', '必填，同类脚本名称唯一，最多 512 字节；用于在表映射下拉框中识别脚本。'],
    ['脚本正文（script）', '必填，1–65536 字节（64 KiB，按 UTF-8 字节计算）。保存时检查语法；process 函数、返回值和行操作在执行时检查。'],
    ['执行超时（timeout_ms）', '每行脚本执行的时间上限，含顶层代码；填写整数 0–5000，单位毫秒。0 使用默认 100ms，新建表单默认 100ms。'],
    ['描述（description）', '可选，用于记录适用表、字段要求和业务用途，不参与脚本执行。'],
    ['表映射中的 Lua 脚本（script_id）', '选择脚本后执行，留空时不执行脚本。Lua 是唯一的数据处理器。修改被实际引用脚本的正文或超时前，须暂停或停止全部关联通道并等待排空；名称、描述可直接编辑。'],
  ],
  methodsTitle: 'row 方法',
  methods: [
    ['row:kind()', '返回小写字符串 insert、update 或 delete，分别表示插入、更新、删除。'],
    ['row:get(column)', 'column 为源列名字符串。插入/更新读取当前 After 镜像，删除读取 Before 镜像；返回字符串、布尔值或 nil。SQL 数值返回精确字符串。'],
    ['row:before(column)', 'column 为源列名字符串，读取变更前的 Before 镜像；未提供该列时为 nil。更新时可配合 get 比较前后值。'],
    ['row:columns()', '返回按事件顺序排列的列名数组，Lua 下标从 1 开始，可用 ipairs 遍历；修改这个返回数组不会改变事件列。'],
    ['row:column_kind(column)', '返回传输类型 string、binary、number、bit、year、enum 或 set；未知列或缺失类型信息返回空字符串。这里不是 MySQL 的具体 DDL 类型名。'],
    ['row:set(column, value [, column_kind])', '修改当前镜像中的非主键列，无返回值；插入/更新改 After，删除改 Before。value 只能是字符串、布尔值或 nil，Lua number 不允许写入。不传 column_kind 时沿用已有类型，新列默认 string；支持的类型见下表。新列会加入事件列清单，但目标字段须已存在，列映射也须允许它通过。'],
    ['row:drop(column)', '从本次事件的前后镜像及列元信息中移除非主键列，无返回值；不删除数据库字段，也不等于写入 SQL NULL。'],
  ],
  keyRestriction: 'set/drop 的列名最多 128 字节，以英文字母或下划线开头，后续只能包含英文字母、数字、下划线或 $。主键列不允许修改或移除，不能改变事件类型、库表路由或事件身份。读取和写入请使用事件中的列名及大小写。',
  typesTitle: '列类型与写入值',
  types: [
    ['string', '文本值用 Lua 字符串；日期、时间和 JSON 文本也通过字符串传递。例：row:set("status", "ready", "string")。'],
    ['number', '整数、BIGINT、DECIMAL 等使用精确数字字符串，不能传 Lua number。例：row:set("amount", "12.50", "number")；大整数也须保留为字符串。'],
    ['binary', 'Lua 字符串保存原始字节，不是 Base64 文本。例：row:set("payload", row:get("payload"), "binary")。'],
    ['bit', '使用无符号 64 位整数字符串，也可用 false/true 分别写入 0/1。'],
    ['year', '使用 "0" 或 "1901"–"2155"。请传年份字符串，年份 1 不合法。'],
    ['enum / set', '沿用源字段的枚举标签或集合成员表示。SET 的数值成员掩码在原值为掩码时保持其表示；请按目标字段定义传值。'],
    ['nil', 'row:set("remark", nil) 写入 SQL NULL，目标列须允许 NULL；row:drop("remark") 则从本次同步数据中移除该列。'],
  ],
  decimalTitle: '精确数值运算',
  decimalIntroduction: '不要用 tonumber 后再计算金额或大整数，以免 Lua 浮点数丢失精度。以下函数的两个参数都必须是数字字符串；不能直接传数字字面量。',
  decimal: [
    ['decimal.add(a, b)', '相加，返回数字字符串，例如 decimal.add("0.10", "0.20") 返回 "0.3"。'],
    ['decimal.sub(a, b)', '相减，返回数字字符串。'],
    ['decimal.mul(a, b)', '相乘，返回数字字符串。'],
    ['decimal.compare(a, b)', '比较，返回 -1、0 或 1；可用于判断大小，不必转浮点数。'],
  ],
  limits: [
    ['每行独立', 'Lua 虚拟机通过池复用，每次调用使用隔离环境。顶层变量会重新初始化，不要用全局变量累加跨行状态。'],
    ['SQL NULL 与缺列', '两者都可能读到 nil。如需区分，请先确认源端提供完整行镜像。'],
    ['执行失败', '脚本超时、非法写入或返回值不符合约定会使当前处理失败。重试和跳过遵循管道策略。默认超时 100 ms。'],
    ['可用函数', '支持 type、tostring、assert、error、pairs、ipairs、pcall 等受限基础函数，math 不含 random 和 randomseed。'],
    ['table 与 string', '支持 table.getn/maxn/insert/remove/concat 和 string.byte/char/len/lower/upper/sub/reverse/concat/rep。大小写转换只处理 ASCII 字母。'],
    ['禁止访问', '不开放 os、io、debug、require、print、文件或网络。不要在脚本中存放密码。'],
  ],
} as const

export const luaScriptExamples = [
  {
    label: '字段格式',
    title: '将地区代码转为大写',
    description: '适用于包含 region_code 字符串列的映射。保留空值和删除事件，保存后在表映射中选择此脚本。',
    code: `function before_write(row, schema)
  if row:kind() ~= "delete" then
    local code = row:get("region_code")
    if code ~= nil then
      row:set("region_code", string.upper(code))
    end
  end
  return row
end`,
  },
  {
    label: '版本冲突',
    title: '比较版本号后解决写入冲突',
    description: '需要数值列 version 和 LUA 冲突策略。缺少版本号时返回错误。覆盖可能影响其他唯一键，请先在测试库验证。',
    code: `function conflict_resolver(src, dst, schema)
  local a, b = src:get("version"), dst:get("version")
  if a == nil or b == nil then
    return "error"
  end
  if decimal.compare(a, b) > 0 then
    return "overwrite"
  end
  return "ignore"
end`,
  },
  {
    label: '过滤与金额',
    title: '按状态过滤并精确调整金额',
    description: '适用于含非主键 status（文本）、amount（数值）列的表；先保留删除事件，再过滤 status 为 ignore 的插入/更新，转换状态大小写并给金额加 0.01。',
    code: `function process(row)
  if row:kind() == "delete" then
    return true
  end

  local status = row:get("status")
  if status == "ignore" then
    return false
  end
  if status ~= nil then
    row:set("status", string.upper(status))
  end

  local amount = row:get("amount")
  if amount ~= nil then
    row:set("amount", decimal.add(amount, "0.01"), "number")
  end
  return true
end`,
  },
  {
    label: '计算增量',
    title: '使用更新前的值计算增量',
    description: 'amount 为数值列；更新事件同时提供前后值时，计算差值写入非主键 amount_delta。目标表须预先建立 amount_delta 数值列，映射规则须允许此列；不完整镜像不会补造旧值。',
    code: `function process(row)
  if row:kind() == "update" then
    local current = row:get("amount")
    local previous = row:before("amount")
    if current ~= nil and previous ~= nil then
      row:set("amount_delta", decimal.sub(current, previous), "number")
    end
  end
  return true
end`,
  },
  {
    label: '空值与排除列',
    title: '处理空值并排除内部字段',
    description: '仅用于源端提供完整行、remark 和 internal_note 均为非主键列的场景。将空 remark 改为空字符串，并从本次同步事件中排除 internal_note；删除事件原样保留。',
    code: `function process(row)
  if row:kind() == "delete" then
    return true
  end
  if row:get("remark") == nil then
    row:set("remark", "", "string")
  end
  row:drop("internal_note")
  return true
end`,
  },
] as const
