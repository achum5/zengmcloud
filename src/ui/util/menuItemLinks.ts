import type { ReactNode } from "react";
import type {
	MenuItemHeader,
	MenuItemLink,
	MenuItemText,
} from "../../common/types.ts";
import { helpers } from "./helpers.ts";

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

// The college side (LevelSwitch) has its own menu: a page with a college
// version opens it (its collegePath, or a team page (schoolTeam) the side's
// school's), college pages with no pro twin show up (collegeSide), and pro
// pages with neither (contracts, trades, the draft) drop out. The pro side
// has no collegeSide items.
export const forCollegeSide = <
	T extends MenuItemLink | MenuItemHeader | MenuItemText,
>(
	menuItem: T | null,
	collegeSideTid: number | undefined,
): T | null => {
	if (menuItem === null || menuItem.type === "text") {
		return menuItem;
	}
	if (collegeSideTid === undefined) {
		return menuItem.type === "link" && menuItem.collegeSide ? null : menuItem;
	}
	if (menuItem.proSide) {
		return null;
	}
	if (menuItem.type === "header") {
		return menuItem;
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
	if (menuItem.pro) {
		return null;
	}
	return menuItem;
};
