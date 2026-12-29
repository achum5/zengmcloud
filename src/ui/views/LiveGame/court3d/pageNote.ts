import { onWorkersUp } from "./held.ts";

// A NOTE KEPT ON THE DEVICE WHILE SOMETHING IS ON THE PAGE, for the page that
// comes after to find if this one goes with it on - iOS says nothing of a page
// it lets go of. Only while the page is visible (one gone in the background is
// not this one's doing), taken off as it is left or loaded again, and kept up to
// date as builders go up and down (`says`: what there is to say of it now).
export const makePageNote = (key: string, says: () => object) => {
	const off = () => {
		try {
			localStorage.removeItem(key);
		} catch {
			// (Nowhere to keep it.)
		}
	};
	const again = () => {
		if (document.visibilityState !== "visible") {
			off();
			return;
		}
		try {
			localStorage.setItem(key, JSON.stringify(says()));
		} catch {
			// (Nowhere to keep it.)
		}
	};
	// (By how many.)
	let kept = 0;
	let stop: (() => void) | undefined;
	return {
		again,
		// Kept from now, till what comes back is called - by the last of them, if
		// there are several.
		keep: (): (() => void) => {
			kept += 1;
			if (kept === 1) {
				stop = onWorkersUp(again);
				document.addEventListener("visibilitychange", again);
				window.addEventListener("pagehide", off);
				window.addEventListener("pageshow", again);
			}
			again();
			let over = false;
			return () => {
				if (over) {
					return;
				}
				over = true;
				kept -= 1;
				if (kept > 0) {
					again();
					return;
				}
				stop?.();
				document.removeEventListener("visibilitychange", again);
				window.removeEventListener("pagehide", off);
				window.removeEventListener("pageshow", again);
				off();
			};
		},
		// The page before's, if it went so: told once.
		left: (): string | undefined => {
			try {
				const kept = localStorage.getItem(key) ?? undefined;
				localStorage.removeItem(key);
				return kept;
			} catch {
				return undefined;
			}
		},
	};
};
