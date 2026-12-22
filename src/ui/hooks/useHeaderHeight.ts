import { useEffect, useState } from "react";

// How tall the header is: its bar, and any row under it - the live scores, a
// catch-up. What sticks right under it does so by this: --header-height in
// CSS, headerHeight() in code.

const BAR_HEIGHT = 52;
let height = BAR_HEIGHT;
export const headerHeight = () => height;

// For the header itself: the ref to put on it.
export const useHeaderHeight = () => {
	const [header, setHeader] = useState<HTMLElement | null>(null);

	useEffect(() => {
		if (!header) {
			return;
		}
		const set = (px: number) => {
			// (The bar alone is a fraction over.)
			const next = px < BAR_HEIGHT + 8 ? BAR_HEIGHT : Math.floor(px);
			if (next !== height) {
				height = next;
				document.documentElement.style.setProperty(
					"--header-height",
					`${next}px`,
				);
			}
		};
		const observer = new ResizeObserver(() => {
			set(header.offsetHeight);
		});
		observer.observe(header);
		return () => {
			observer.disconnect();
			set(BAR_HEIGHT);
		};
	}, [header]);

	return setHeader;
};
