// THIS BROWSER'S SETTINGS, AS THE PAGE HAD THEM: read here as they were
// then; what the court keeps (the picture's finest, say - see
// resolution.ts) kept here and written back to the page's (`kept`).
export const storeFrom = (
	had: Record<string, string>,
	kept: (key: string, value: string | null) => void,
): Storage => {
	const m = new Map(Object.entries(had));
	return {
		getItem: (key) => m.get(key) ?? null,
		setItem: (key, value) => {
			m.set(key, String(value));
			kept(key, String(value));
		},
		removeItem: (key) => {
			m.delete(key);
			kept(key, null);
		},
		clear: () => {
			for (const key of m.keys()) {
				kept(key, null);
			}
			m.clear();
		},
		key: (i) => [...m.keys()][i] ?? null,
		get length() {
			return m.size;
		},
	};
};
