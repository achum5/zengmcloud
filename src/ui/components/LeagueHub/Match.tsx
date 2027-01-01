import clsx from "clsx";
import type { CSSProperties, ReactNode } from "react";
import { bannerColors } from "../TeamBanner.tsx";
import { lastName, Picture, teamVars } from "./FrontPage.tsx";
import { Logo, RankTag } from "./GameCard.tsx";

// A GAME, TEAM AGAINST TEAM: at each end a team's logo on its colors, by it its
// name with its record (or its points), and between them what there is to know
// of the game - with, under it, a man of each side's. The Daily Schedule's
// cards (HubGame.tsx), a game's page in the sportsbook (GameBook.tsx) and the
// Nightly Recap's story (RecapStory.tsx). It's as wide as what it's in, a
// .hub-game.

export type MatchMan = { pid: number; name: string; cols: [string, string][] };

// What a man averages, for his line.
export const averageCols = ({
	ast,
	pts,
	reb,
}: {
	ast: number;
	pts: number;
	reb: number;
}): MatchMan["cols"] => [
	[pts.toFixed(1), "PTS"],
	[reb.toFixed(1), "REB"],
	[ast.toFixed(1), "AST"],
];

// How wide a word is in this page's bold type, in ems, near enough.
const emsOf = (text: string) => {
	let ems = 0;
	for (const letter of text) {
		ems += /[MWmw]/.test(letter)
			? 0.92
			: /[ '.Iijl|]/.test(letter)
				? 0.32
				: /[frt-]/.test(letter)
					? 0.43
					: /[\d&A-Z]/.test(letter)
						? 0.72
						: 0.62;
	}
	return Math.max(ems, 0.5);
};

// As big as the side has room for: whole on one line, or on two where that
// would be too small to read (see .hub-match-name).
const fitVars = (text: string) =>
	({
		"--line": emsOf(text),
		"--word": Math.max(...text.split(" ").map(emsOf)),
	}) as CSSProperties;

// A team at its end: its logo on its colors, then its name with its points, or
// with its record going in. (No `href` where the whole match is a way to
// something: a button can't have links in it.)
export const MatchTeam = ({
	children,
	colors,
	home = false,
	href,
	logo,
	lost = false,
	name,
	pts,
	rank,
	region,
	seed,
}: {
	// Its record, and what else goes by it.
	children?: ReactNode;
	colors: string[] | undefined;
	home?: boolean;
	href?: string;
	logo: string | undefined;
	lost?: boolean;
	name: string;
	pts?: number;
	rank?: number;
	region: string;
	seed?: number;
}) => {
	const Tag = href === undefined ? "span" : "a";
	return (
		<Tag
			className={clsx("hub-match-team", {
				"hub-match-home": home,
				"hub-match-lost": lost,
			})}
			style={teamVars(colors)}
			href={href}
		>
			<span className="hub-match-end">
				<Logo url={logo} size={44} on={bannerColors(colors).bg} />
			</span>
			<span className="hub-match-words">
				<span
					className="hub-match-region"
					style={fitVars(`${seed ?? rank ?? ""} ${region.toUpperCase()}`)}
				>
					<RankTag rank={rank} seed={seed} />
					{region}
				</span>
				<span className="hub-match-name" style={fitVars(name)}>
					{name}
				</span>
				{pts === undefined ? null : (
					<span className="hub-match-pts">{pts}</span>
				)}
				<span className="hub-match-record">{children}</span>
			</span>
		</Tag>
	);
};

export const Match = ({
	mid,
	teams: [awayEnd, homeEnd],
}: {
	// Between the teams: when it is, how it stands or that it's over, its line,
	// its story.
	mid: ReactNode;
	teams: [ReactNode, ReactNode];
}) => (
	<div className="hub-match">
		{awayEnd}
		<div className="hub-match-mid">{mid}</div>
		{homeEnd}
	</div>
);

// Under the teams, small: a man of each side's, at its end.
export const MatchMen = ({
	hrefOf,
	men: [homeMan, awayMan],
	season,
	tids: [homeTid, awayTid],
}: {
	// (None: as MatchTeam's.)
	hrefOf?: (pid: number) => string;
	// Home first, as everywhere.
	men: [MatchMan | undefined, MatchMan | undefined];
	season: number;
	tids: [number, number];
}) => {
	const Tag = hrefOf ? "a" : "span";
	return homeMan || awayMan ? (
		<div className="hub-match-men">
			{(
				[
					[awayMan, awayTid],
					[homeMan, homeTid],
				] as const
			).map(([man, tid], i) => (
				<div key={i}>
					{man ? (
						<Tag href={hrefOf?.(man.pid)} title={man.name}>
							<span className="hub-pic-man">
								<Picture lazy pid={man.pid} season={season} tid={tid} />
							</span>
							<span className="hub-match-man">
								<b>{lastName(man.name)}</b>
								<span>
									{man.cols.map(([value, label]) => (
										<span key={label}>
											{value}
											<small>{label}</small>
										</span>
									))}
								</span>
							</span>
						</Tag>
					) : null}
				</div>
			))}
		</div>
	) : null;
};
