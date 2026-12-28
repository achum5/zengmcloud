import { Dropdown } from "../Dropdown.tsx";
import DropdownLinks from "../DropdownLinks.tsx";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import type { MenuItemHeader, MenuItemLink } from "../../../common/types.ts";
import { useCallback } from "react";
import type { LeagueUrlParts } from "../../router/types.ts";

type Props = {
	parts?: LeagueUrlParts;
};

const NewWindowLink = ({ parts }: Props) => {
	const handleClick = useCallback(() => {
		const url = parts ? helpers.leagueUrl(parts) : document.URL;

		// Window name is set to the current time, so each window has a unique name and thus a new window is always opened
		window.open(
			`${url}?w=popup`,
			String(Date.now()),
			"height=600,width=800,scrollbars=yes",
		);
	}, [parts]);
	return (
		<svg
			xmlns="http://www.w3.org/2000/svg"
			width="13"
			height="13"
			viewBox="0 0 272.8 272.9"
			className="new_window ms-2"
			onClick={handleClick}
		>
			<title>Open in new window</title>
			<path fill="none" strokeWidth="20" d="M60 10h203v203H60z" />
			<path
				d="M107 171L216 55v75-75h-75"
				fill="none"
				strokeWidth="30"
				strokeLinejoin="bevel"
			/>
			<path d="M205 40h26v15h-26z" />
			<path d="M10 50v223" strokeWidth="20" />
			<path d="M10 263h213M1 60h60M213 220v46" strokeWidth="20" />
		</svg>
	);
};

export const TitleBar = () => {
	const {
		title,
		titleLogo,
		customMenu,
		hideNewWindow,
		jumpTo,
		jumpToSeason,
		dropdown,
		moreInfoSeason,
		moreInfoTid,
		lid,
		titleBarHidden,
	} = useLocal([
		"title",
		"titleLogo",
		"customMenu",
		"hideNewWindow",
		"jumpTo",
		"jumpToSeason",
		"dropdown",
		"moreInfoSeason",
		"moreInfoTid",
		"lid",
		"titleBarHidden",
	]);

	// (A page with a header of its own in place of it - a game's page, the
	// refreshed look: see useHideTitleBar.)
	if (title === undefined || titleBarHidden > 0) {
		return null;
	}

	const menuItems: MenuItemHeader[] = [];

	if (jumpTo) {
		// Sometimes the season will be some nonsense like "all", in which case we can't generally use
		// it (although maybe it would be good to in some cases).
		const season =
			typeof jumpToSeason === "number" ? String(jumpToSeason) : undefined;
		menuItems.push({
			type: "header",
			long: "Jump To",
			short: "Jump To",
			league: true,
			children: [
				{
					type: "link",
					league: true,
					path: ["standings", season],
					text: "Standings",
				},
				{
					type: "link",
					league: true,
					path: ["playoffs", season],
					text: "Playoffs",
				},
				{
					type: "link",
					league: true,
					path: ["history", season],
					text: "Season Summary",
				},
				{
					type: "link",
					league: true,
					path: ["league_finances", season],
					text: "Finances",
				},
				{
					type: "link",
					league: true,
					path: ["news", "all", season],
					text: "News Feed",
				},
				...((__SPORT === "basketball"
					? [
							{
								type: "link",
								league: true,
								path: ["season_so_far", season],
								text: "Season So Far",
							},
						]
					: []) as MenuItemLink[]),
				{
					type: "link",
					league: true,
					path: ["draft_history", season],
					text: "Draft",
				},
				{
					type: "link",
					league: true,
					path: ["leaders", season],
					text: "Leaders",
				},
				{
					type: "link",
					league: true,
					path: ["team_stats", season],
					text: "Team Stats",
				},
				{
					type: "link",
					league: true,
					path: ["player_ratings", "all", season],
					text: "Player Ratings",
				},
				{
					type: "link",
					league: true,
					path: ["player_stats", "all", season],
					text: "Player Stats",
				},
				{
					type: "link",
					league: true,
					path: ["player_bios", "all", season],
					text: "Player Bios",
				},
			],
		});
	}

	if (moreInfoSeason !== undefined && moreInfoTid !== undefined) {
		const team = helpers.getTeamUrlPart(moreInfoTid);
		menuItems.push({
			type: "header",
			long: "More Info",
			short: "More",
			league: true,
			children: [
				{
					type: "link",
					league: true,
					path: ["player_ratings", team, moreInfoSeason],
					text: "Player Ratings",
				},
				{
					type: "link",
					league: true,
					path: ["player_stats", team, moreInfoSeason],
					text: "Player Stats",
				},
				{
					type: "link",
					league: true,
					path: ["player_bios", team, moreInfoSeason],
					text: "Player Bios",
				},
			],
		});
	}

	if (customMenu) {
		menuItems.push(customMenu);
	}

	// (A dropdown that is the page's title, in the heading in its place.)
	const titleDropdown = dropdown?.fields.some((field) => field.asTitle)
		? dropdown
		: undefined;

	return (
		<aside className="navbar navbar-border navbar-light justify-content-start title-bar flex-shrink-0  py-0">
			<h1>
				{titleDropdown ? (
					<Dropdown asTitle dropdown={titleDropdown} />
				) : titleLogo ? (
					<>
						<img
							src={titleLogo.imgURL}
							alt={title}
							className="title-bar-logo"
						/>
						{titleLogo.text !== "" ? ` ${titleLogo.text}` : null}
					</>
				) : (
					title
				)}
				{!hideNewWindow ? <NewWindowLink /> : null}
			</h1>
			{dropdown ? <Dropdown dropdown={dropdown} /> : null}
			<DropdownLinks
				className="ms-auto title-bar-right-links"
				hideTitle
				inLeague
				lid={lid}
				menuItems={menuItems}
			/>
		</aside>
	);
};
