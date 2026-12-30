import { create } from "zustand";
import { routeInfos } from "./routeInfos.ts";
import { getLevelSideNow } from "./levelSideNow.ts";
import type { LinkPreviewTarget } from "../../common/linkPreview.ts";

// A QUICK LOOK AT WHAT A LINK OPENS, for every link in the game: hover it with
// a mouse, or press and hold it on a touch screen, and a card shows what's
// behind it (components/LinkPreview). One listener for the whole page reads
// the link's own address against the route table, so any link to a kind of
// page that has a card gets one, wherever it is; nothing is wired link by
// link. What opens a game with no address of its own (a game still to come's
// link opens the schedule; a live score is a button) names it in
// data-preview-game.
//
// A held touch opens nothing, and the browser's own long-press menu and link
// preview are off on the game's links (see link-preview.scss).

const HOVER_MS = 300;
const HOLD_MS = 450;
const MOVE_PX = 10;

// Links that move around the app rather than point at something: menus,
// tabs and page numbers.
const NO_PREVIEW =
	".dropdown-menu, .sidebar-inner, .nav, .pagination, [data-no-link-preview]";

// THE ROUTE TABLE, as segments, and which views' pages have a card.
const ROUTES = Object.entries(routeInfos)
	.filter(([path]) => path.startsWith("/l/:lid/"))
	.map(([path, view]) => ({ segments: path.split("/").slice(1), view }));

// A team in an address: its abbrev and tid ("BOS_2"), or a school's (not
// the draft's or free agents' lists).
const TEAM = /^([^_]*_)?\d+$/;
const isTeam = (team: string | undefined): team is string =>
	team !== undefined && TEAM.test(team);

const KINDS: Partial<
	Record<
		string,
		(params: Record<string, string>) => LinkPreviewTarget | undefined
	>
> = {
	gameLog: ({ gid }) =>
		gid !== undefined && /^\d+$/.test(gid)
			? { kind: "game", gid: Number(gid) }
			: undefined,
	sportsbookGame: ({ gid }) =>
		gid !== undefined && /^\d+$/.test(gid)
			? { kind: "game", gid: Number(gid) }
			: undefined,
	// A team's page, or a school's.
	roster: ({ team, season }) =>
		isTeam(team) ? { kind: "team", team, season } : undefined,
	teamHistory: ({ team }) =>
		isTeam(team) ? { kind: "franchise", team } : undefined,
	// A night of games: one day, or today's or last night's.
	dailySchedule: ({ season, day, cid, type }) =>
		season !== undefined &&
		(/^\d+$/.test(season) ||
			season === "today" ||
			season === "yesterday" ||
			season === "college") &&
		(day === undefined || /^\d+$/.test(day))
			? { kind: "day", season, day, cid, type }
			: undefined,
	playoffSeries: ({ season, team, opp }) =>
		season !== undefined && /^\d+$/.test(season) && isTeam(team) && isTeam(opp)
			? { kind: "series", season, team, opp }
			: undefined,
	rivalry: ({ team, opp }) =>
		isTeam(team) && isTeam(opp) ? { kind: "rivalry", team, opp } : undefined,
	// A season's standings (the college side's: one conference's).
	standings: ({ season, type, conf }) =>
		(season === undefined || /^\d+$/.test(season)) &&
		(type !== "college" || conf !== undefined)
			? { kind: "standings", season, type, conf }
			: undefined,
	// A season: its summary, or its playoffs (that season's only).
	history: ({ season, type }) =>
		season !== undefined && /^\d+$/.test(season)
			? { kind: "season", season, type }
			: undefined,
	playoffs: ({ season, type, tourney }) =>
		season !== undefined && /^\d+$/.test(season) && tourney === undefined
			? {
					kind: "season",
					season,
					type: type === "college" ? "college" : undefined,
					exact: true,
				}
			: undefined,
	autoPlaySchedule: () => ({ kind: "autoPlay" }),
	draftHistory: ({ season }) =>
		season !== undefined && /^\d+$/.test(season)
			? { kind: "draft", season }
			: undefined,
	tradeSummary: ({ eid }) =>
		eid !== undefined && /^\d+$/.test(eid)
			? { kind: "trade", eid: Number(eid) }
			: undefined,
	player: ({ pid, level }) =>
		pid !== undefined && /^\d+$/.test(pid)
			? {
					kind: "player",
					pid: Number(pid),
					// (On the side it opens on: the link's own, or the screen's.)
					level:
						level === "pro" || level === "college" ? level : getLevelSideNow(),
				}
			: undefined,
};

// What a league page's path points at, if its page has a card. Pure.
export const linkPreviewOfPath = (
	pathname: string,
): LinkPreviewTarget | undefined => {
	const parts = pathname.split("/").slice(1);
	if (parts.at(-1) === "") {
		parts.pop();
	}
	for (const { segments, view } of ROUTES) {
		if (segments.length !== parts.length) {
			continue;
		}
		const params: Record<string, string> = {};
		let matches = true;
		for (const [i, segment] of segments.entries()) {
			const part = parts[i]!;
			if (segment.startsWith(":")) {
				try {
					params[segment.slice(1)] = decodeURIComponent(part);
				} catch {
					matches = false;
					break;
				}
			} else if (segment !== part) {
				matches = false;
				break;
			}
		}
		if (matches) {
			return KINDS[view]?.(params);
		}
	}
	return undefined;
};

// The link under an event's target and what it points at, if it has a card.
export const linkPreviewOf = (
	target: EventTarget | null,
): { link: HTMLElement; target: LinkPreviewTarget } | undefined => {
	const link =
		target instanceof Element
			? target.closest<HTMLElement>("a, [data-preview-game]")
			: null;
	if (!link || link.closest(NO_PREVIEW)) {
		return;
	}
	const gid = link.dataset.previewGame;
	if (gid !== undefined && /^\d+$/.test(gid)) {
		return { link, target: { kind: "game", gid: Number(gid) } };
	}
	const href = link.getAttribute("href");
	if (!href) {
		return;
	}
	let url;
	try {
		url = new URL(href, window.location.href);
	} catch {
		return;
	}
	if (url.origin !== window.location.origin) {
		return;
	}
	const preview = linkPreviewOfPath(url.pathname);
	return preview ? { link, target: preview } : undefined;
};

// THE CARD SHOWING NOW, for components/LinkPreview.
export type LinkPreviewShown = {
	target: LinkPreviewTarget;
	// Its address, or for what has none, opening it.
	href?: string;
	open: () => void;
	// Where the link is on screen.
	rect: { left: number; top: number; right: number; bottom: number };
	// Opened by a held touch: the card can be tapped, and goes over the
	// finger. By a mouse: it's only a look, and goes under the pointer.
	touch: boolean;
	// The day's auto play sim time, when the link is on such a day (see
	// simTimeTip.ts): the card has it in place of the bubble.
	simTime?: string;
};

export const useLinkPreviewStore = create<{
	shown: LinkPreviewShown | undefined;
}>(() => ({ shown: undefined }));

const show = (link: HTMLElement, target: LinkPreviewTarget, touch: boolean) => {
	if (!link.isConnected) {
		return;
	}
	const { left, top, right, bottom } = link.getBoundingClientRect();
	useLinkPreviewStore.setState({
		shown: {
			target,
			href: link instanceof HTMLAnchorElement ? link.href : undefined,
			open: () => {
				link.click();
			},
			rect: { left, top, right, bottom },
			touch,
			simTime:
				link.closest(".sim-time-day")?.getAttribute("data-sim-time") ??
				undefined,
		},
	});
};

export const hideLinkPreview = () => {
	if (useLinkPreviewStore.getState().shown) {
		useLinkPreviewStore.setState({ shown: undefined });
	}
};

const inCard = (target: EventTarget | null) =>
	target instanceof Element && !!target.closest(".link-preview");

// A link with a card has no browser tooltip too (its title, over the card):
// the title is taken off what the pointer is on, up through the link and
// round it, and kept as the link's label for a screen reader.
const dropTitles = (target: EventTarget | null, link: HTMLElement) => {
	let el = target instanceof Element ? target : null;
	while (el && el !== document.body) {
		const title = el.getAttribute("title");
		if (title !== null) {
			if (el === link && !link.hasAttribute("aria-label") && title !== "") {
				link.setAttribute("aria-label", title);
			}
			el.removeAttribute("title");
		}
		el = el.parentElement;
	}
};

let installed = false;

export const installLinkPreviews = () => {
	if (installed || typeof document === "undefined") {
		return;
	}
	installed = true;

	// HOVER, with a mouse (not the mouse events a tap makes).
	let hovered: HTMLElement | undefined;
	let hoverTimer: number | undefined;
	// Where the mouse last clicked.
	const clickedAt = { x: Number.NaN, y: Number.NaN };
	document.addEventListener(
		"pointerover",
		(event) => {
			if (event.pointerType !== "mouse") {
				return;
			}
			const found = linkPreviewOf(event.target);
			if (found) {
				dropTitles(event.target, found.link);
			}
			if (found?.link === hovered) {
				return;
			}
			// (The page moved under a mouse that didn't: nothing's pointed at.)
			if (event.clientX === clickedAt.x && event.clientY === clickedAt.y) {
				return;
			}
			window.clearTimeout(hoverTimer);
			hideLinkPreview();
			hovered = found?.link;
			if (found) {
				hoverTimer = window.setTimeout(() => {
					if (hovered === found.link) {
						show(found.link, found.target, false);
					}
				}, HOVER_MS);
			}
		},
		true,
	);
	document.addEventListener(
		"pointerout",
		(event) => {
			if (event.pointerType !== "mouse" || !hovered) {
				return;
			}
			const to = event.relatedTarget;
			if (to instanceof Node && hovered.contains(to)) {
				return;
			}
			window.clearTimeout(hoverTimer);
			hovered = undefined;
			hideLinkPreview();
		},
		true,
	);
	document.addEventListener(
		"pointerdown",
		(event) => {
			if (event.pointerType === "mouse") {
				clickedAt.x = event.clientX;
				clickedAt.y = event.clientY;
				window.clearTimeout(hoverTimer);
				hovered = undefined;
				hideLinkPreview();
			}
		},
		true,
	);

	// PRESS AND HOLD, on a touch screen.
	let press:
		| {
				x: number;
				y: number;
				timer: number;
				link: HTMLElement;
				target: LinkPreviewTarget;
		  }
		| undefined;
	// This touch turned into a hold, so it opens nothing.
	let held = false;
	let swallowClicksUntil = 0;

	const cancel = () => {
		if (press) {
			window.clearTimeout(press.timer);
			press = undefined;
		}
	};

	document.addEventListener(
		"touchstart",
		(event) => {
			cancel();
			held = false;
			// (A tap on the card opens what it shows; anywhere else puts it away.)
			if (!inCard(event.target)) {
				hideLinkPreview();
			}
			const touch = event.touches[0];
			const found = linkPreviewOf(event.target);
			if (event.touches.length !== 1 || !touch || !found) {
				return;
			}
			press = {
				x: touch.clientX,
				y: touch.clientY,
				...found,
				timer: window.setTimeout(() => {
					if (press) {
						held = true;
						show(press.link, press.target, true);
						press = undefined;
					}
				}, HOLD_MS),
			};
		},
		{ capture: true, passive: true },
	);

	document.addEventListener(
		"touchmove",
		(event) => {
			const touch = event.touches[0];
			if (
				press &&
				touch &&
				Math.hypot(touch.clientX - press.x, touch.clientY - press.y) > MOVE_PX
			) {
				cancel();
			}
		},
		{ capture: true, passive: true },
	);

	document.addEventListener(
		"touchend",
		(event) => {
			cancel();
			if (held && !document.querySelector(".link-preview-touch")) {
				// (Lifted before the card was there: nothing was looked at, so it
				// was a slow tap, and opens the link.)
				held = false;
				hideLinkPreview();
			}
			if (held) {
				held = false;
				// (No click from this touch: it was a look, not a tap.)
				if (event.cancelable) {
					event.preventDefault();
				}
				swallowClicksUntil = Date.now() + 600;
			}
		},
		{ capture: true, passive: false },
	);

	document.addEventListener(
		"touchcancel",
		() => {
			cancel();
		},
		{ capture: true, passive: true },
	);

	document.addEventListener(
		"click",
		(event) => {
			if (Date.now() < swallowClicksUntil) {
				event.preventDefault();
				event.stopPropagation();
				return;
			}
			// (Opening the card's link, or anything else: the card goes, once
			// the click has done its work.)
			window.setTimeout(hideLinkPreview, 0);
		},
		true,
	);

	// iOS lifts a held link to be dragged (its name and address in a bubble
	// over the card): a held link isn't dragged.
	document.addEventListener(
		"dragstart",
		(event) => {
			if (press || held) {
				event.preventDefault();
			}
		},
		true,
	);

	// Android's long-press menu for a link (open in new tab...) would cover it.
	document.addEventListener(
		"contextmenu",
		(event) => {
			if (press || held) {
				event.preventDefault();
			}
		},
		true,
	);

	window.addEventListener(
		"scroll",
		(event) => {
			if (!inCard(event.target)) {
				hideLinkPreview();
			}
		},
		{ capture: true, passive: true },
	);
	window.addEventListener("resize", hideLinkPreview, { passive: true });
};
