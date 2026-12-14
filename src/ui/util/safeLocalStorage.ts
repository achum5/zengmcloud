// Handle quota errors and localStorage being undefined/null (and a worker's,
// where there is none but what it is given - see court3d/courtThread.ts)

export const safeLocalStorage = {
	getItem(key: string) {
		if (!globalThis.localStorage) {
			return null;
		}

		return globalThis.localStorage.getItem(key);
	},

	setItem(key: string, value: string) {
		if (!globalThis.localStorage) {
			return;
		}

		try {
			globalThis.localStorage.setItem(key, value);
		} catch (error) {
			if (error.name !== "QuotaExceededError") {
				throw error;
			}
		}
	},

	removeItem(key: string) {
		if (!globalThis.localStorage) {
			return;
		}

		return globalThis.localStorage.removeItem(key);
	},

	keys() {
		if (!globalThis.localStorage) {
			return [];
		}

		const keys: string[] = [];
		for (let i = 0; i < globalThis.localStorage.length; i++) {
			const key = globalThis.localStorage.key(i);
			if (key !== null) {
				keys.push(key);
			}
		}
		return keys;
	},
};
