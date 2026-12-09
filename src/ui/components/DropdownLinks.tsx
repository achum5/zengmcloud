import clsx from "clsx";
import { memo, useCallback, useId, useState } from "react";
import type { MouseEvent, ReactNode } from "react";
import { Dropdown, Nav } from "react-bootstrap";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { useCollegeTeamTid } from "./Controller/LevelSwitch.tsx";
import { forCollegeSide, forSchool } from "../util/menuItemLinks.ts";
import { hiddenForLeagueType } from "../util/menuItems.tsx";
import type {
	MenuItemLink,
	MenuItemHeader,
	MenuItemText,
} from "../../common/types.ts";
import { stayOrLeaveOpen } from "../util/stayOrLeaveOpen.ts";

// Where the top menus go from their names to their short labels: md in
// stock BBGM; lg in a league, whose top bar also holds the date, the season,
// the Pro/College switch and more menus.
// (Class names written out whole, for the production CSS purge.)
type ShortBelow = "md" | "lg";
const SHORT_CLASSES = {
	md: { long: "d-none d-md-inline", short: "d-md-none" },
	lg: { long: "d-none d-lg-inline", short: "d-lg-none" },
};

type TopMenuToggleProps = {
	long: string;
	openID?: string;
	short: string;
	shortBelow: ShortBelow;
	toggle?: (a: MouseEvent<HTMLAnchorElement>) => void;
};

const TopMenuToggle = ({
	long,
	openID,
	short,
	shortBelow,
	toggle,
}: TopMenuToggleProps) => {
	const id = useId();
	const handleMouseEnter = useCallback(
		(event: MouseEvent<any>) => {
			if (openID !== undefined && openID !== long && toggle) {
				toggle(event);
			}
		},
		[long, openID, toggle],
	);
	return (
		<Dropdown.Toggle as={Nav.Link} id={id} onMouseEnter={handleMouseEnter}>
			<span className={SHORT_CLASSES[shortBelow].long}>{long}</span>
			<span className={SHORT_CLASSES[shortBelow].short} title={long}>
				{short}
			</span>
		</Dropdown.Toggle>
	);
};

const TopMenuDropdown = ({
	children,
	hideTitle,
	long,
	short,
	openID,
	onToggle,
	shortBelow,
}: {
	children: ReactNode;
	hideTitle?: boolean;
	long: string;
	onToggle: (a: string, b: MouseEvent<HTMLAnchorElement>) => void;
	openID?: string;
	short: string;
	shortBelow: ShortBelow;
}) => {
	const toggle = useCallback(
		(event: any) => onToggle(long, event),
		[long, onToggle],
	);
	return (
		<Dropdown show={openID === long} onToggle={toggle} as={Nav.Item}>
			<TopMenuToggle
				long={long}
				short={short}
				shortBelow={shortBelow}
				openID={openID}
				toggle={toggle}
			/>
			<Dropdown.Menu
				align="end"
				style={{
					maxHeight: "calc(100vh - 100%)",
					overflowY: "auto",
				}}
			>
				{!hideTitle ? (
					<Dropdown.Header
						className={clsx(
							"d-none d-sm-block",
							SHORT_CLASSES[shortBelow].short,
						)}
					>
						{long}
					</Dropdown.Header>
				) : null}
				{children}
			</Dropdown.Menu>
		</Dropdown>
	);
};

const getText = (text: MenuItemLink["text"]) => {
	if (Object.hasOwn(text as any, "top")) {
		// @ts-expect-error
		return text.top;
	}

	return text;
};

const makeAnchorProps = (menuItem: MenuItemLink) => {
	let href;
	let rel;
	let target;

	if (typeof menuItem.path === "string") {
		href = menuItem.path;

		if (menuItem.path.startsWith("http")) {
			rel = "noopener";
			target = "_blank";
		}
	} else if (Array.isArray(menuItem.path)) {
		href = helpers.leagueUrl(menuItem.path);
	}

	const onClick = menuItem.onClick;

	return {
		onClick,
		href,
		rel,
		target,
	};
};

const MenuItem = ({
	collegeTeamTid,
	godMode,
	hideTitle,
	inLeague,
	lid,
	menuItem: menuItemIn,
	openID,
	onToggle,
	root,
	shortBelow,
}: {
	// The Team menu on the college side: the school it opens.
	collegeTeamTid?: number;
	godMode?: boolean;
	hideTitle?: boolean;
	inLeague: boolean | undefined;
	lid: number | undefined;
	menuItem: MenuItemLink | MenuItemHeader | MenuItemText;
	onToggle: (a: string, b: MouseEvent<HTMLAnchorElement>) => void;
	openID?: string;
	root: boolean;
	shortBelow: ShortBelow;
}) => {
	// Read here rather than threaded down: one leaf needs it, and the flag has
	// nothing to do with the components in between. Before the early returns,
	// because it is a hook.
	// (Re-rendered as the college phase moves: Stay or Leave's link.)
	useLocal(["collegePhase"]);
	const { college, collegeLevel, rotationPlans, socialFeed } = useLocal([
		"college",
		"collegeLevel",
		"rotationPlans",
		"socialFeed",
		// (Not read here: forCollegeSide's league names, kept current.)
		"leagueName",
		"collegeLeagueName",
	]);
	const collegeSideTid = useCollegeTeamTid();
	const menuItem = forCollegeSide(
		forSchool(menuItemIn, collegeTeamTid),
		collegeSideTid,
	);

	if (menuItem === null) {
		return null;
	}

	if (menuItem.type === "text") {
		return <Dropdown.Header>{menuItem.text}</Dropdown.Header>;
	}

	if (!menuItem.league && inLeague) {
		return null;
	}

	if (!menuItem.nonLeague && !inLeague) {
		return null;
	}

	if (menuItem.type === "link") {
		if (menuItem.commandPaletteOnly) {
			return null;
		}

		if (menuItem.godMode && !godMode) {
			return null;
		}

		if (menuItem.socialFeed && !socialFeed) {
			return null;
		}

		if (menuItem.stayOrLeave && !stayOrLeaveOpen()) {
			return null;
		}

		if (menuItem.rotationPlans && !rotationPlans) {
			return null;
		}

		if (hiddenForLeagueType(menuItem, college, collegeLevel)) {
			return null;
		}

		if (menuItem.text === "Switch League") {
			return null;
		}

		const anchorProps = makeAnchorProps(menuItem);

		if (typeof menuItem.path === "string") {
			anchorProps.href = menuItem.path;

			if (menuItem.path.startsWith("http")) {
				anchorProps.rel = "noopener";
				anchorProps.target = "_blank";
			}
		} else if (Array.isArray(menuItem.path)) {
			anchorProps.href = helpers.leagueUrl(menuItem.path);
		}

		if (menuItem.onClick) {
			anchorProps.onClick = menuItem.onClick;
		}

		if (root) {
			return (
				<Nav.Item>
					<Nav.Link {...anchorProps}>
						{menuItem.prefix}
						{getText(menuItem.text)}
					</Nav.Link>
				</Nav.Item>
			);
		}

		return (
			<Dropdown.Item
				{...anchorProps}
				className={clsx({
					"god-mode": menuItem.godMode,
				})}
			>
				{menuItem.prefix}
				{getText(menuItem.text)}
			</Dropdown.Item>
		);
	}

	if (menuItem.type === "header") {
		if (menuItem.collegeLevel && !collegeLevel) {
			return null;
		}
		const children = menuItem.children
			.map((child, i) => (
				<MenuItem
					collegeTeamTid={menuItem.teamMenu ? collegeSideTid : undefined}
					godMode={godMode}
					lid={lid}
					inLeague={inLeague}
					key={i}
					menuItem={child}
					openID={openID}
					onToggle={onToggle}
					root={false}
					shortBelow={shortBelow}
				/>
			))
			.filter((element) => element !== null);

		if (children.length === 0) {
			return null;
		}

		return (
			<TopMenuDropdown
				hideTitle={hideTitle}
				long={menuItem.long}
				short={menuItem.short}
				openID={openID}
				onToggle={onToggle}
				shortBelow={shortBelow}
			>
				{children}
			</TopMenuDropdown>
		);
	}

	throw new Error(`Unknown menuItem.type "${(menuItem as any).type}"`);
};

type DropdownLinksProps = {
	className?: string;
	godMode?: boolean;
	hideTitle?: boolean;
	inLeague: boolean | undefined;
	lid: number | undefined;
	menuItems: (MenuItemLink | MenuItemHeader)[];
};

const DropdownLinks = memo(
	({
		className,
		godMode,
		hideTitle,
		inLeague,
		lid,
		menuItems,
	}: DropdownLinksProps) => {
		const [openID, setOpenID] = useState<string | undefined>();
		const handleTopMenuToggle = useCallback(
			(id: string, event: MouseEvent<HTMLAnchorElement>) => {
				if (event.currentTarget && event.currentTarget.focus) {
					event.currentTarget.focus();
				}

				setOpenID(id === openID ? undefined : id);
			},
			[openID],
		);
		return (
			<Nav navbar className={clsx(className, "dropdown-links navbar-nav")}>
				{menuItems.map((menuItem, i) => (
					<MenuItem
						godMode={godMode}
						lid={lid}
						hideTitle={hideTitle}
						inLeague={inLeague}
						key={i}
						menuItem={menuItem}
						openID={openID}
						onToggle={handleTopMenuToggle}
						root
						shortBelow={inLeague ? "lg" : "md"}
					/>
				))}
			</Nav>
		);
	},
);

export default DropdownLinks;
