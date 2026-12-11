import { safeLocalStorage } from "../../util/safeLocalStorage.ts";

// EVERY TABLE SETTING SAVED ON THIS DEVICE, in one place: what each table
// keeps (under "<key>:<table name>") and the rows per page all tables share.
// The table layouts file (Global Settings) is built from this list, so a
// setting added here goes into the file with no other change.
export const TABLE_SETTING_KEYS = [
	// Column order, and which columns are hidden
	"DataTableColOrder",
	"DataTableFilters",
	"DataTableSort",
	"DataTableStickyCols",
] as const;
export type TableSettingKey = (typeof TABLE_SETTING_KEYS)[number];

const PER_PAGE_KEY = "perPage";

// What a saved value of each key may be (a file from another device is
// checked against these before anything of it is saved here).
const isIndex = (x: unknown) => Number.isInteger(x) && (x as number) >= 0;
const VALID: Record<TableSettingKey, (value: unknown) => boolean> = {
	DataTableColOrder: (value) =>
		Array.isArray(value) &&
		value.every(
			(x) =>
				x === null ||
				(typeof x === "object" &&
					isIndex(x.colIndex) &&
					(x.hidden === undefined || typeof x.hidden === "boolean")),
		),
	DataTableFilters: (value) =>
		Array.isArray(value) && value.every((x) => typeof x === "string"),
	DataTableSort: (value) =>
		Array.isArray(value) &&
		value.every(
			(x) =>
				Array.isArray(x) &&
				x.length === 2 &&
				isIndex(x[0]) &&
				(x[1] === "asc" || x[1] === "desc"),
		),
	DataTableStickyCols: (value) =>
		value === 0 || value === 1 || value === 2 || value === 3,
};

// (Told when a table's settings change, for another table of the same name
// on the page - see DataTable's syncSettings.)
export const SETTINGS_EVENT = "bbgm-datatable-settings";
const tell = (name: string) => {
	if (typeof window !== "undefined") {
		setTimeout(() => {
			window.dispatchEvent(new CustomEvent(SETTINGS_EVENT, { detail: name }));
		}, 0);
	}
};

const storageKey = (key: TableSettingKey, name: string) => `${key}:${name}`;

const readJSON = (raw: string | null) => {
	if (raw === null) {
		return;
	}
	try {
		return JSON.parse(raw);
	} catch {
		return;
	}
};

class SettingsCache {
	disabled: boolean;

	name: string;

	constructor(name: string, disabled: boolean) {
		this.name = name;
		this.disabled = disabled;
	}

	set(key: TableSettingKey, value: unknown) {
		if (this.disabled) {
			return;
		}

		safeLocalStorage.setItem(storageKey(key, this.name), JSON.stringify(value));
		tell(this.name);
	}

	get(key: TableSettingKey) {
		if (this.disabled) {
			return;
		}

		return readJSON(safeLocalStorage.getItem(storageKey(key, this.name)));
	}

	clear(key: TableSettingKey) {
		if (this.disabled) {
			return;
		}

		safeLocalStorage.removeItem(storageKey(key, this.name));
		tell(this.name);
	}

	clearAll() {
		for (const key of TABLE_SETTING_KEYS) {
			this.clear(key);
		}
	}
}

export const getPerPage = () => {
	const perPage = Number.parseInt(safeLocalStorage.getItem(PER_PAGE_KEY) ?? "");
	return Number.isNaN(perPage) ? 10 : perPage;
};

export const setPerPage = (perPage: number) => {
	safeLocalStorage.setItem(PER_PAGE_KEY, String(perPage));
};

// THE TABLE LAYOUTS FILE: every table's saved settings on this device, to
// load on another.
const FILE_VERSION = 1;

type TableSettings = Partial<Record<TableSettingKey, unknown>>;

export type TableSettingsFile = {
	tableSettings: number;
	perPage?: number;
	tables: Record<string, TableSettings>;
};

export const exportTableSettings = (): TableSettingsFile => {
	const tables: Record<string, TableSettings> = {};
	for (const fullKey of safeLocalStorage.keys()) {
		const colon = fullKey.indexOf(":");
		const key = fullKey.slice(0, colon) as TableSettingKey;
		if (colon < 0 || !TABLE_SETTING_KEYS.includes(key)) {
			continue;
		}
		const value = readJSON(safeLocalStorage.getItem(fullKey));
		if (value === undefined || !VALID[key](value)) {
			continue;
		}
		const name = fullKey.slice(colon + 1);
		tables[name] ??= {};
		tables[name][key] = value;
	}

	const sortedTables: Record<string, TableSettings> = {};
	for (const name of Object.keys(tables).sort()) {
		sortedTables[name] = tables[name]!;
	}

	return {
		tableSettings: FILE_VERSION,
		perPage:
			safeLocalStorage.getItem(PER_PAGE_KEY) === null
				? undefined
				: getPerPage(),
		tables: sortedTables,
	};
};

// Each table in the file takes the file's settings in place of this device's
// (a setting it doesn't have goes back to the table's default); tables not in
// the file are left as they are. Returns how many tables were loaded.
export const importTableSettings = (file: unknown) => {
	if (
		!file ||
		typeof file !== "object" ||
		!("tableSettings" in file) ||
		typeof file.tableSettings !== "number" ||
		file.tableSettings > FILE_VERSION ||
		!("tables" in file) ||
		!file.tables ||
		typeof file.tables !== "object"
	) {
		throw new Error("That is not a table layouts file.");
	}
	const { perPage } = file as { perPage?: unknown };
	const tables = file.tables as Record<string, unknown>;

	let count = 0;
	for (const [name, settings] of Object.entries(tables)) {
		if (!settings || typeof settings !== "object") {
			continue;
		}
		const cache = new SettingsCache(name, false);
		for (const key of TABLE_SETTING_KEYS) {
			const value = (settings as TableSettings)[key];
			if (value !== undefined && VALID[key](value)) {
				cache.set(key, value);
			} else {
				cache.clear(key);
			}
		}
		count += 1;
	}

	if (Number.isInteger(perPage) && (perPage as number) > 0) {
		setPerPage(perPage as number);
	}

	return count;
};

export default SettingsCache;
