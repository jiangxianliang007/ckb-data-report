# 2027 Global Public Holidays — ICS → Discord

2027 年 CKBA 全球节假日通知（**12 个地区**，包括 Mexico City）。本目录独立于旧版 `holiday_notify/notify_holidays.py`：旧版本继续使用 Notion；本版本只读取经过审核的 `holidays.ics`，按**下个月**的日期筛选事件并向 Discord 推送英文提醒。

## 目录

```text
holiday_notify/
├── notify_holidays.py             # 旧版：Notion → Discord（保持不变）
└── ics_2027/
    ├── notify_holidays.py         # 新版：ICS → Discord
    ├── holidays.ics               # 2027 全年数据（166 条 VEVENT）
    ├── requirements.txt
    ├── .env.example
    ├── .gitignore
    └── README.md
```

## 支持范围和数据注意事项

`[CN]` Mainland China、`[HK]` Hong Kong、`[PH]` Philippines、`[MY]` Malaysia、`[US]` United States、`[JP]` Japan、`[CA]` Canada、`[AU]` Australia、`[UK]` United Kingdom、`[MK]` North Macedonia、`[CH]` Switzerland、`[MX]` Mexico City。

- 数据文件覆盖 **2027 年**，共 **166 条**日历事件，含部分州/省/州郡适用的假期；这不是所有地区所有假期的完整清单。
- `[CN]` Working Day / make-up work 表示**调休补班日**，不是休假日。
- 区域性事件的 `SUMMARY` 通常带 `(Regional)`，详细适用地区写在 `DESCRIPTION`。**当前 Discord 消息仅输出名称和日期，不会自动展开 DESCRIPTION 中的适用州属**；请勿把 Regional 事件当作全地区统一放假。
- 瑞士仅收录全国共同的节假日；加拿大、英国等部分地方性节假日仍需按办公室所在地补充。菲律宾部分 Eid 日期以及部分地区的宗教假日，可能由当地后续公告调整。
- 如政府公告有变，先核实并修改 ICS，再用于正式人事/排班通知。**此文件不是实时官方数据源**。
- 当前文件适合 2026 年末预告 2027 年，以及 2027 年内下一个月的通知；到了 2027 年 12 月，目标是 2028 年 1 月，脚本会拒绝过期资料，必须先更新年度数据。

## 安装（Ubuntu / macOS）

```bash
cd holiday_notify/ics_2027
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

编辑 `.env`，填入实际的 `DISCORD_WEBHOOK`。**不要把 .env、Webhook URL 或任何私有 Google Calendar iCal 地址提交到 GitHub。**

脚本默认读取自身所在目录的 `holidays.ics`，与命令执行时的当前工作目录无关。

## 预览与发送

```bash
# 测试 2027 年 3 月通知（不会发送 Discord）
python3 notify_holidays.py --date 2027-02-20 --dry-run

# 预览从当前运行日期计算的下个月
python3 notify_holidays.py --dry-run

# 真正发送：需配置 DISCORD_WEBHOOK
python3 notify_holidays.py
```

指定其他本地文件，或可选的 HTTPS ICS URL：

```bash
python3 notify_holidays.py --ics /srv/holidays.ics --dry-run
python3 notify_holidays.py --url 'https://example.org/team-holidays.ics' --dry-run
```

也可通过 `HOLIDAY_ICS_PATH` / `HOLIDAY_ICS_URL` 环境变量设置。**URL 优先于本地文件**；请只使用可信的 HTTPS 来源。生产环境建议使用版本化、经过审核的本地 ICS。

**注意：不加 `--dry-run` 就会向 Discord 真实推送。** 脚本本身不做月末判断，也没有重复发送保护；应由外部定时任务确保每月只运行一次。

## cron（例：每月最后一天 23:00，服务器本地时区）

```cron
0 23 * * * [ "$(date -d tomorrow +\%d)" = "01" ] && cd /opt/ckb-data-report/holiday_notify/ics_2027 && /opt/ckb-data-report/holiday_notify/ics_2027/.venv/bin/python notify_holidays.py >> /var/log/ckba-holiday-notify.log 2>&1
```

这个写法适用于 GNU `date`（例如 Ubuntu）。注意：`crontab` 中需要转义 `%`；本地时区由服务器/cron 配置决定。如果在 CI 中运行，可以使用计划任务，而不是修改 Python 内部日期逻辑。建议使用 `flock` 防止重入；正式 Discord Webhook 调用不具备事务性，人工重试可能重复发消息。

## ICS 事件规范

单个事件示例：

```ics
BEGIN:VEVENT
UID:example-20270101@ckba-holidays
DTSTART;VALUE=DATE:20270101
DTEND;VALUE=DATE:20270102
SUMMARY:[MX] New Year's Day
DESCRIPTION:Scope: Mexico City / federal mandatory rest day
END:VEVENT
```

- `SUMMARY` 以两字母代码开头，格式 `[MX] Name`；支持 `UK`，也接受 `GB` 作为英国别名。
- 必须是全天事件（`DTSTART;VALUE=DATE:YYYYMMDD`）。`DTEND` **不含最后一天**，单日假期应写成下一日；跨月假期只要与目标月有交集就会入选。
- `DESCRIPTION` 可以记录范围、确认状态和官方来源。脚本自动按地区和日期分组，同名同日重复记录会被去重；不解析 `RRULE` 重复规则。
- 修改事件时尽量保留原 `UID`。Google Calendar 可能对重复导入产生重复事件，已导入年度数据后不要盲目整年重新导入。

## 数据维护流程

1. 按国家及地方政府最新公告逐一核实日期、补休规则和适用地区。
2. 更新本目录的 `holidays.ics`，保留 `[国家代码]`、`UID`、`DESCRIPTION` 来源与范围。
3. 用 `--date YYYY-MM-DD --dry-run` 检查受影响月份，尤其春节、Eid 与区域补休日。
4. 提交 PR 审核，通过后更新服务器；正式运行前检查文件年份和 Discord 预览。
5. 新年度发布时制作新的年度数据文件，不建议让生产通知任务直接爬取未经审核的各国政府网页。

旧版 Notion 通知任务如果仍在 cron 上运行，**请先关闭或迁移旧 cron**，否则同一个月可能发出两份通知。
