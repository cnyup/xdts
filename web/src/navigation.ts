import {
  Bell,
  BellRing,
  ChartNoAxesCombined,
  Database,
  FileClock,
  FileCode,
  GitFork,
  Layers,
  LayoutDashboard,
  Network,
  Radio,
  ScanLine,
  ScrollText,
  Send,
  ShieldCheck,
  ShieldUser,
  SquareTerminal,
  Table2,
  Users,
  Workflow,
  HardDriveDownload,
} from 'lucide-react'
import type { LucideIcon } from 'lucide-react'
import type { Page, Role, AccessRole } from './model'

interface Item {
  page: Page
  icon: LucideIcon
}
export const navigation: { label: string; items: Item[] }[] = [
  {
    label: '工作台',
    items: [
      { page: 'overview', icon: LayoutDashboard },
      { page: 'topology', icon: Network },
    ],
  },
  {
    label: '数据同步',
    items: [
      { page: 'channels', icon: Layers },
      { page: 'pipelines', icon: Workflow },
      { page: 'mappings', icon: Table2 },
      { page: 'fullsync', icon: HardDriveDownload },
      { page: 'consistency_checks', icon: ScanLine },
    ],
  },
  {
    label: '连接与资源',
    items: [
      { page: 'sources', icon: Database },
      { page: 'nodes', icon: Radio },
      { page: 'transport', icon: GitFork },
      { page: 'scripts', icon: FileCode },
    ],
  },
  {
    label: '监控与运维',
    items: [
      { page: 'metrics', icon: ChartNoAxesCombined },
      { page: 'positions', icon: FileClock },
      { page: 'logs', icon: ScrollText },
      { page: 'commands', icon: SquareTerminal },
    ],
  },
  {
    label: '告警中心',
    items: [
      { page: 'alarms', icon: Bell },
      { page: 'alarm_rules', icon: BellRing },
      { page: 'notification_receivers', icon: Send },
    ],
  },
  {
    label: '系统管理',
    items: [
      { page: 'users', icon: Users },
      { page: 'roles', icon: ShieldUser },
      { page: 'audit', icon: ShieldCheck },
    ],
  },
]

export function accessible(page: Page, role: Role, roles: AccessRole[] = []) {
  if (role === 'ADMIN' || page === 'overview') return true
  if (page === 'users' || page === 'roles' || page === 'transport') return false
  if (role === 'VIEWER' || role === 'OPERATOR') return true
  const grants = roles.find((item) => item.id === role)?.permissions
  return !!grants?.[page === 'topology' ? 'pipelines' : page]
}

export const summaries: Record<Page, string> = {
  overview: '查看管道健康状态、写入趋势与当前告警',
  topology: '沿数据源查看上下游关系、事务环路与 DDL 传播方向',
  channels: '按通道统一启停管道，同一通道下的管道共享同步策略',
  pipelines: '管理从源库到目标库的同步路径，跟踪每条管道的运行状态',
  mappings: '定义源表到目标表的路由、字段映射和转换规则',
  fullsync: '跟踪各管道最近一次全量任务的扫描、写入和批次进度',
  consistency_checks: '比对源库与目标库，复查已发现的差异并按需修复',
  sources: '管理 MySQL 连接，在所属节点测试连通性和浏览元数据',
  nodes: '管理设备、生成部署包并查看节点心跳与配置版本',
  transport: '查看业务节点间的实际连接、管理端路由和中继负载',
  scripts: '维护库表映射使用的 Lua 过滤与转换脚本',
  metrics: '按节点和管道分析写入趋势、位点差与各阶段耗时',
  positions: '检查各阶段上报的 Binlog 位置与 GTID 集合',
  logs: '查看实时和历史日志，按批次追踪采集、转换、写入与位点保存',
  commands: '跟踪下发到节点的命令、执行进度与应答',
  alarms: '查看正在发生的告警和历史恢复记录',
  alarm_rules: '为管道设置触发条件、通知时段和恢复策略',
  notification_receivers: '管理钉钉、飞书、企业微信和 Webhook 通知渠道',
  users: '管理控制台账号、角色归属和启用状态',
  roles: '配置各功能的读写权限，查看角色成员与授权范围',
  audit: '追踪配置变更与运维操作',
}
