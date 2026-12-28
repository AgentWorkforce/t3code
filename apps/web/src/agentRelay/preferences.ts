import { useState } from "react";

export const RELAY_ENABLED_KEY = "t3.agent-relay.enabled.v1";
export const RELAY_PARENTS_KEY = "t3.agent-relay.parents.v1";

/** Only nonsecret preferences belong here. Connection credentials stay in React memory. */
export function readPreference<T>(
  key: string,
  fallback: T,
  valid: (value: unknown) => value is T,
): T {
  try {
    const raw = localStorage.getItem(key);
    if (raw === null) return fallback;
    const value: unknown = JSON.parse(raw);
    return valid(value) ? value : fallback;
  } catch {
    return fallback;
  }
}

export function usePreference<T>(key: string, fallback: T, valid: (value: unknown) => value is T) {
  const [value, setValue] = useState(() => readPreference(key, fallback, valid));
  const [storageError, setStorageError] = useState(false);
  function update(next: T) {
    setValue(next);
    try {
      localStorage.setItem(key, JSON.stringify(next));
      setStorageError(false);
    } catch {
      setStorageError(true);
    }
  }
  return [value, update, storageError] as const;
}

export function isBoolean(value: unknown): value is boolean {
  return typeof value === "boolean";
}

export function isParentLinks(value: unknown): value is Record<string, string> {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    Object.values(value).every((entry) => typeof entry === "string")
  );
}
