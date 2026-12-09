import { collegeBrandName } from "../../common/collegeBrands.ts";
import { leagueWord, withLeagueWord } from "../../common/leagueWord.ts";
import type { ReactNode } from "react";
import type {
	MenuItemHeader,
	MenuItemLink,
	MenuItemText,
} from "../../common/types.ts";
import { helpers } from "./helpers.ts";
import { collegeStandingsUrlParts, sidOfTid } from "../../common/college.ts";
import type { LeagueUrlParts } from "../router/types.ts";
import { local } from "./local.ts";

export const getText = (
	text: MenuItemLink["text"],
): Exclude<ReactNode, null | undefined | number | boolean> => {
	if (typeof text === "object" && "side" in text) {
		return text.side;
	}

	return text;
};

export const makeAnchorProps = (
	menuItem: MenuItemLink,
	onMenuItemClick: () => void,
	closeBeforeOnClickResolves?: boolean,
): {
	onClick: () => void;
	href?: string;
	rel?: string;
	target?: string;
} => {
	let href;
	let rel;
	let target;

	if (typeof menuItem.path === "string") {
		href = menuItem.path;

		if (menuItem.path.startsWith("http")) {
			rel = "noopener";
			target = "_blank";
		}
	} else if (menuItem.path !== undefined) {
		href = helpers.leagueUrl(menuItem.path);
	}

	const onClick = async () => {
		if (menuItem.onClick) {
			if (closeBeforeOnClickResolves) {
				onMenuItemClick();
			}

			// Don't close menu if response is false
			const response = await menuItem.onClick();

			if (response !== false && !closeBeforeOnClickResolves) {
				onMenuItemClick();
			}
		} else {
			onMenuItemClick();
		}
	};

	return {
		onClick,
		href,
		rel,
		target,
	};
};

// A Team menu item on the college side (collegeTeamTid, LevelSwitch.tsx):
// the school's version of its page, or nothing if there's none.
export const forSchool = <
	T extends MenuItemLink | MenuItemHeader | MenuItemText,
>(
	menuItem: T,
	collegeTeamTid: number | undefined,
): T | null => {
	if (collegeTeamTid === undefined || menuItem.type !== "link") {
		return menuItem;
	}
	if (menuItem.collegePath) {
		// (forCollegeSide opens its college version.)
		return menuItem;
	}
	if (!menuItem.schoolTeam || !Array.isArray(menuItem.path)) {
		return null;
	}
	return {
		...menuItem,
		path: [menuItem.path[0], helpers.getTeamUrlPart(collegeTeamTid)],
	} as T;
};

// A school's conference's tournament's page (bare "conf", which opens the
// side's school's, if its conference isn't known).
export const schoolConfTourneyUrl = (
	tid: number,
	season: number | string = "current",
): LeagueUrlParts => {
	const cid = local.getState().schoolInfoCache[sidOfTid(tid)]?.cid;
	return [
		"playoffs",
		season,
		"college",
		cid !== undefined ? `conf_${cid}` : "conf",
	] as LeagueUrlParts;
};

// A school's conference's standings (bare, which opens the side's school's,
// if its conference isn't known).
export const schoolConfStandingsUrl = (
	tid: number,
	season: number | "current" = "current",
): LeagueUrlParts =>
	collegeStandingsUrlParts(
		season,
		local.getState().schoolInfoCache[sidOfTid(tid)]?.cid,
	);

// The college side (LevelSwitch) has its own menu: a page with a college
// version opens it (its collegePath, or a team page (schoolTeam) the side's
// school's), college pages with no pro twin show up (collegeSide), and pro
// pages with neither (contracts, trades, the draft) drop out. The pro side
// has no collegeSide items.
const sideItem = <T extends MenuItemLink | MenuItemHeader | MenuItemText>(
	menuItem: T | null,
	collegeSideTid: number | undefined,
): T | null => {
	if (menuItem === null || menuItem.type === "text") {
		return menuItem;
	}
	if (collegeSideTid === undefined) {
		if (menuItem.type === "link") {
			if (menuItem.collegeSide) {
				return null;
			}
			if (menuItem.proPath && local.getState().collegeLevel) {
				return { ...menuItem, path: menuItem.proPath } as T;
			}
		}
		return menuItem;
	}
	if (menuItem.proSide) {
		return null;
	}
	if (menuItem.type === "header") {
		return menuItem;
	}
	if (menuItem.schoolConfStandings) {
		return {
			...menuItem,
			path: schoolConfStandingsUrl(collegeSideTid),
		} as T;
	}
	if (menuItem.collegePath) {
		return {
			...menuItem,
			path: menuItem.collegePath,
			text: menuItem.collegeText ?? menuItem.text,
		} as T;
	}
	if (menuItem.schoolTeam && Array.isArray(menuItem.path)) {
		return {
			...menuItem,
			path: [menuItem.path[0], helpers.getTeamUrlPart(collegeSideTid)],
		} as T;
	}
	if (menuItem.schoolConf && Array.isArray(menuItem.path)) {
		return {
			...menuItem,
			path: schoolConfTourneyUrl(collegeSideTid),
		} as T;
	}
	if (menuItem.pro) {
		return null;
	}
	return menuItem;
};

export const forCollegeSide = <
	T extends MenuItemLink | MenuItemHeader | MenuItemText,
>(
	menuItem: T | null,
	collegeSideTid: number | undefined,
): T | null => {
	const out = sideItem(menuItem, collegeSideTid);
	// (A college page a School Info file names: its real name. A page with a
	// pro twin (collegePath) is branded on the college side only.)
	if (
		out?.type === "link" &&
		out.collegeBrand &&
		(collegeSideTid !== undefined || !out.collegePath)
	) {
		return {
			...out,
			text: collegeBrandName(local.getState().collegeBrands, out.collegeBrand),
		};
	}
	// (The league's own name for "League": NBA, or NCAA on the college side.)
	if (out !== null && out.type !== "text" && out.leagueWord) {
		const word = leagueWord(local.getState(), collegeSideTid !== undefined);
		if (word !== "League") {
			if (out.type === "header") {
				// ("NBA" is short enough as it is.)
				return {
					...out,
					long: word,
					short: word.length <= 4 ? word : word.slice(0, 1),
				};
			}
			if (typeof out.text === "string") {
				return { ...out, text: withLeagueWord(out.text, word) };
			}
		}
	}
	return out;
};
