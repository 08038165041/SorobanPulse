import { useMemo } from "react";
import { useTranslation } from "react-i18next";

const RELATIVE_UNITS: [Intl.RelativeTimeFormatUnit, number][] = [
  ["year", 60 * 60 * 24 * 365],
  ["month", 60 * 60 * 24 * 30],
  ["day", 60 * 60 * 24],
  ["hour", 60 * 60],
  ["minute", 60],
  ["second", 1],
];

/**
 * Locale- and timezone-aware formatters built on Intl. Always format numbers,
 * dates and durations through this hook rather than toLocaleString() or string
 * concatenation so the output follows the selected language.
 */
export function useFormat() {
  const { i18n } = useTranslation();
  const locale = i18n.resolvedLanguage ?? i18n.language;

  return useMemo(() => {
    const timeZone = Intl.DateTimeFormat().resolvedOptions().timeZone;
    const number = new Intl.NumberFormat(locale);
    const dateTime = new Intl.DateTimeFormat(locale, {
      dateStyle: "medium",
      timeStyle: "medium",
      timeZone,
    });
    const time = new Intl.DateTimeFormat(locale, { timeStyle: "short", timeZone });
    const hours = new Intl.NumberFormat(locale, {
      style: "unit",
      unit: "hour",
      unitDisplay: "short",
      maximumFractionDigits: 0,
    });
    const relative = new Intl.RelativeTimeFormat(locale, { numeric: "auto" });

    return {
      locale,
      timeZone,
      number: (value: number) => number.format(value),
      dateTime: (value: string | number | Date) => dateTime.format(new Date(value)),
      time: (value: string | number | Date) => time.format(new Date(value)),
      hours: (seconds: number) => hours.format(Math.floor(seconds / 3600)),
      relative: (value: string | number | Date, now = Date.now()) => {
        const diffSeconds = (new Date(value).getTime() - now) / 1000;
        const [unit, size] =
          RELATIVE_UNITS.find(([, s]) => Math.abs(diffSeconds) >= s) ?? RELATIVE_UNITS[5];
        return relative.format(Math.round(diffSeconds / size), unit);
      },
      /**
       * Deterministic, locale-independent timestamp for dashboard filter values.
       * Always emits UTC ISO-8601 (`YYYY-MM-DDTHH:mm:ss.sssZ`) so filter state is
       * stable across locales and timezones. Invalid/untrusted input yields "".
       */
      filterTimestamp: (value: string | number | Date | null | undefined) =>
        formatFilterTimestamp(value),
    };
  }, [locale]);
}

const ISO_TIMESTAMP_PATTERN =
  /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?)?$/;

/**
 * Normalizes an untrusted timestamp into a deterministic UTC ISO-8601 string
 * suitable for dashboard filter values. Returns "" for invalid input.
 */
export function formatFilterTimestamp(
  value: string | number | Date | null | undefined,
): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed || !ISO_TIMESTAMP_PATTERN.test(trimmed)) return "";
    const parsed = Date.parse(trimmed);
    if (!Number.isFinite(parsed)) return "";
    return new Date(parsed).toISOString();
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) return "";
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? "" : date.toISOString();
  }
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? "" : value.toISOString();
  }
  return "";
}
