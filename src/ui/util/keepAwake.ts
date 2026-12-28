// The screen stays on while something long runs: a phone that goes to sleep
// stops the page, and what it was doing.
export const keepAwake = async <T>(run: () => Promise<T>): Promise<T> => {
	let lock: WakeLockSentinel | undefined;
	let done = false;
	const hold = async () => {
		try {
			// (The browser lets go of it whenever the page is out of view.)
			if (document.visibilityState === "visible") {
				const newLock = await navigator.wakeLock?.request("screen");
				if (done) {
					await newLock?.release();
				} else {
					lock = newLock;
				}
			}
		} catch {
			// Not in this browser, or not now (low battery)
		}
	};

	document.addEventListener("visibilitychange", hold);
	void hold();
	try {
		return await run();
	} finally {
		done = true;
		document.removeEventListener("visibilitychange", hold);
		void lock?.release().catch(() => {});
	}
};
