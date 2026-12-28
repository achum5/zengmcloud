export const isStorageFullError = (error: any): boolean =>
	!!error &&
	(error.name === "QuotaExceededError" ||
		/quota|disk (is )?full|enough space|no space left/i.test(
			String(error.message),
		));

// How much more the browser says it would keep, in bytes (undefined: it
// doesn't say).
export const storageLeft = async (): Promise<number | undefined> => {
	try {
		const { quota, usage } = await navigator.storage.estimate();
		if (quota !== undefined && usage !== undefined) {
			return quota - usage;
		}
	} catch {}
};
