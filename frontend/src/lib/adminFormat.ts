// Admin 面板纯函数（字节格式化、CSV 生成、逗号列表解析），单测见 adminFormat.spec.ts。

const UNITS = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];

/** 字节数 → 人类可读（1024 进制，保留一位小数；负数/未上报返回 "—"）。 */
export function formatBytes(value: number | undefined | null): string {
  if (value === undefined || value === null || !Number.isFinite(value) || value < 0) return "—";
  let size = value;
  let unit = 0;
  while (size >= 1024 && unit < UNITS.length - 1) {
    size /= 1024;
    unit++;
  }
  return unit === 0 ? `${size} B` : `${size.toFixed(1)} ${UNITS[unit]}`;
}

/** unix ms → 本地时间字符串（缺省返回 "—"）。 */
export function formatTimestamp(value: number | undefined | null): string {
  if (value === undefined || value === null || !Number.isFinite(value) || value <= 0) return "—";
  return new Date(value).toLocaleString();
}

/** 逗号/换行分隔 → 去空去重列表。 */
export function parseList(text: string): string[] {
  const out: string[] = [];
  for (const part of text.split(/[\n,]/)) {
    const item = part.trim();
    if (item && !out.includes(item)) out.push(item);
  }
  return out;
}

function csvCell(value: unknown): string {
  const text = value === undefined || value === null ? "" : Array.isArray(value) ? value.join(" ") : String(value);
  return /[",\n\r]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

/** 行对象 → RFC 4180 CSV（列顺序由 columns 给出，表头取 label）。 */
export function toCsv<T>(rows: T[], columns: Array<{ key: keyof T & string; label: string }>): string {
  const lines = [columns.map((column) => csvCell(column.label)).join(",")];
  for (const row of rows) {
    lines.push(columns.map((column) => csvCell(row[column.key])).join(","));
  }
  return lines.join("\n") + "\n";
}
