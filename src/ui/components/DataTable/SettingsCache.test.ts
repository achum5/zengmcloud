import { afterEach, assert, beforeEach, test, vi } from "vitest";
import {
	exportTableSettings,
	getPerPage,
	importTableSettings,
} from "./SettingsCache.ts";

const fakeStorage = () => {
	const map = new Map<string, string>();
	return {
		map,
		get length() {
			return map.size;
		},
		key: (i: number) => [...map.keys()][i] ?? null,
		getItem: (key: string) => map.get(key) ?? null,
		setItem: (key: string, value: string) => {
			map.set(key, String(value));
		},
		removeItem: (key: string) => {
			map.delete(key);
		},
	};
};

let storage: ReturnType<typeof fakeStorage>;
beforeEach(() => {
	// (Tables told of changes after the test's own window is gone.)
	vi.useFakeTimers();
	storage = fakeStorage();
	vi.stubGlobal("window", {
		localStorage: storage,
		dispatchEvent: () => true,
	});
});
afterEach(() => {
	vi.clearAllTimers();
	vi.useRealTimers();
	vi.unstubAllGlobals();
});

const ORDER = [{ colIndex: 2 }, { colIndex: 0, hidden: true }, { colIndex: 1 }];

test("a device's table layouts load on another device", () => {
	storage.setItem("DataTableColOrder:PlayerStats", JSON.stringify(ORDER));
	storage.setItem("DataTableSort:PlayerStats", JSON.stringify([[3, "desc"]]));
	storage.setItem("DataTableStickyCols:Roster", "2");
	storage.setItem("perPage", "50");
	storage.setItem("theme", "dark");
	const file = structuredClone(exportTableSettings());

	assert.deepStrictEqual(Object.keys(file.tables), ["PlayerStats", "Roster"]);
	assert.strictEqual(file.perPage, 50);

	// The other device: a layout of its own for one of the same tables, and
	// one for a table the file doesn't have.
	storage = fakeStorage();
	vi.stubGlobal("window", { localStorage: storage, dispatchEvent: () => true });
	storage.setItem("DataTableFilters:PlayerStats", JSON.stringify(["", "C"]));
	storage.setItem("DataTableColOrder:Draft", JSON.stringify([{ colIndex: 1 }]));

	assert.strictEqual(importTableSettings(file), 2);
	assert.deepStrictEqual(
		JSON.parse(storage.getItem("DataTableColOrder:PlayerStats")!),
		ORDER,
	);
	assert.deepStrictEqual(
		JSON.parse(storage.getItem("DataTableSort:PlayerStats")!),
		[[3, "desc"]],
	);
	assert.strictEqual(storage.getItem("DataTableStickyCols:Roster"), "2");
	// The file's table takes the file's settings whole...
	assert.strictEqual(storage.getItem("DataTableFilters:PlayerStats"), null);
	// ...and a table not in it is left alone.
	assert.strictEqual(
		storage.getItem("DataTableColOrder:Draft"),
		JSON.stringify([{ colIndex: 1 }]),
	);
	assert.strictEqual(getPerPage(), 50);
	assert.strictEqual(storage.getItem("theme"), null);
});

test("not a table layouts file, or bad values in one", () => {
	assert.throws(() => importTableSettings({ gameAttributes: [] }));
	assert.throws(() => importTableSettings(null));

	const count = importTableSettings({
		tableSettings: 1,
		perPage: "lots",
		tables: {
			A: { DataTableColOrder: [{ colIndex: "x" }], DataTableStickyCols: 1 },
		},
	});
	assert.strictEqual(count, 1);
	assert.strictEqual(storage.getItem("DataTableColOrder:A"), null);
	assert.strictEqual(storage.getItem("DataTableStickyCols:A"), "1");
	assert.strictEqual(storage.getItem("perPage"), null);
});
