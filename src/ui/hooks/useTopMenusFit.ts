import { useLayoutEffect, useState } from "react";

// How much of the top bar's menus there is room for: their names, their
// letters, or none (they're all in the sidebar too). Asked of the bar itself,
// as what else is in it comes and goes: the Pro/College switch, the date, the
// auto play timer. See .top-menus in light.scss.
// (Class names written out whole, for the production CSS purge.)
const FITS = ["menus-long", "menus-short", "menus-none"] as const;
const MEASURING = "menus-measuring";

// On a phone, never.
const PHONE_WIDTH = 576;

const setFit = (bar: HTMLElement, fit: (typeof FITS)[number]) => {
	bar.classList.remove(...FITS);
	bar.classList.add(fit);
};

const fitMenus = (bar: HTMLElement) => {
	const room = bar.clientWidth;
	if (room === 0) {
		return;
	}
	if (window.innerWidth < PHONE_WIDTH) {
		setFit(bar, "menus-none");
		return;
	}
	// (All in one go, before anything is drawn: as wide as it would like to be
	// with each.)
	bar.classList.add(MEASURING);
	const fit = FITS.find((name) => {
		setFit(bar, name);
		return name === "menus-none" || bar.offsetWidth <= room;
	})!;
	bar.classList.remove(MEASURING);
	setFit(bar, fit);
};

// The ref to put on the bar, whose own className must never change.
export const useTopMenusFit = () => {
	const [bar, setBar] = useState<HTMLElement | null>(null);

	useLayoutEffect(() => {
		if (!bar) {
			return;
		}
		const resizes = new ResizeObserver(() => {
			fitMenus(bar);
		});
		const watch = () => {
			resizes.disconnect();
			resizes.observe(bar);
			for (const child of bar.children) {
				resizes.observe(child);
			}
		};
		const pieces = new MutationObserver(() => {
			watch();
			fitMenus(bar);
		});
		pieces.observe(bar, { childList: true });
		watch();
		fitMenus(bar);
		return () => {
			resizes.disconnect();
			pieces.disconnect();
		};
	}, [bar]);

	return setBar;
};
