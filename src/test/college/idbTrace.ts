// Counts IndexedDB reads by the game code that asked for them, so a test can
// see which lookups grow with league history. Works on fake-indexeddb in
// tests: every read records the calling stack, and every row it hands back
// (getAll results, cursor steps) is counted against that stack.

type Site = { calls: number; rows: number };

const sites = new Map<string, Site>();

const callerOf = (stack: string | undefined) => {
	const frames = (stack ?? "")
		.split("\n")
		.slice(1)
		.map((l) => l.trim())
		.filter(
			(l) =>
				l.includes("/src/worker/") &&
				!l.includes("/src/worker/db/") &&
				!l.includes("idbTrace"),
		)
		.map((l) => {
			const m = /at (?:async )?(\S+) .*\/src\/worker\/(.*?):(\d+):\d+\)?$/.exec(
				l,
			);
			return m ? `${m[1]} ${m[2]}:${m[3]}` : l;
		});
	return frames.slice(0, 3).join(" < ") || "(unknown)";
};

const bump = (key: string, rows: number, call: boolean) => {
	let s = sites.get(key);
	if (!s) {
		s = { calls: 0, rows: 0 };
		sites.set(key, s);
	}
	if (call) {
		s.calls += 1;
	}
	s.rows += rows;
};

export const installIdbTrace = async () => {
	const importNode = (name: string) => import(/* @vite-ignore */ name);
	const FDBObjectStore = (await importNode("fake-indexeddb/lib/FDBObjectStore"))
		.default;
	const FDBIndex = (await importNode("fake-indexeddb/lib/FDBIndex")).default;
	(Error as any).stackTraceLimit = 40;

	for (const Cls of [FDBObjectStore, FDBIndex]) {
		for (const method of [
			"get",
			"getAll",
			"getAllKeys",
			"getKey",
			"count",
			"openCursor",
			"openKeyCursor",
		]) {
			const orig = Cls.prototype[method];
			if (!orig) {
				continue;
			}
			Cls.prototype[method] = function (this: any, ...args: any[]) {
				const req = orig.apply(this, args);
				const name =
					Cls === FDBIndex
						? `${this.objectStore.name}.${this.name}`
						: this.name;
				const key = `${name} ${method} | ${callerOf(new Error().stack)}`;
				bump(key, 0, true);
				req.addEventListener("success", () => {
					const r = req.result;
					const rows = Array.isArray(r)
						? r.length
						: typeof r === "number"
							? 0
							: r == null
								? 0
								: 1;
					bump(key, rows, false);
				});
				return req;
			};
		}
	}
};

// Rows and calls since the last take, biggest first.
export const takeIdbTrace = (top = 40) => {
	const out = [...sites.entries()]
		.map(([site, s]) => ({ site, ...s }))
		.sort((a, b) => b.rows - a.rows || b.calls - a.calls)
		.slice(0, top);
	sites.clear();
	return out;
};
