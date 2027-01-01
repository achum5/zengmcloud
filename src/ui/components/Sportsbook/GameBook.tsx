import { useState, type ReactNode } from "react";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { formatTip } from "../../../common/tipTimes.ts";
import type { View } from "../../../common/types.ts";
import { Excitement } from "../Excitement.tsx";
import { bothLeaders, leaderCols } from "../LeagueHub/LiveCard.tsx";
import {
	averageCols,
	Match,
	MatchMen,
	MatchTeam,
	type MatchMan,
} from "../LeagueHub/Match.tsx";
import { useSchoolRank } from "../SchoolRank.tsx";
import { useBetSlip, type BetSlip } from "./betSlip.ts";
import { BookPage, BookTabs } from "./BookPage.tsx";
import { useBookPicture } from "./BookPicture.tsx";
import {
	BookTeams,
	TeamBar,
	TeamLogo,
	useBarStyle,
	teamUrl,
	useBookTeams,
} from "./bookTeams.tsx";
import {
	gameOffers,
	gamePropOffers,
	offersOf,
	PLAYER_PROPS,
	type PropOffers,
} from "./offers.ts";
import { PriceCell } from "./PriceCell.tsx";
import { useLiveBoard } from "../../hooks/useLiveOdds.ts";
import {
	useLiveFacts,
	useLiveGame,
	useLiveGoingIn,
	useLivePts,
} from "../../hooks/useLiveGames.ts";
import { statusLines } from "../../../common/liveGameStatus.ts";
import { helpers } from "../../util/helpers.ts";

// ONE GAME IN THE BOOK: its two teams in their colors, each one's side of the
// main lines under it, then every prop on it, a kind at a time. On a page of
// its own (views/SportsbookGame.tsx), or over the page it was tapped on
// (BookPopup.tsx).

export type GameBookProps = View<"sportsbookGame">;
type Props = GameBookProps;
type Board = NonNullable<Props["board"]>;
type Going = NonNullable<Props["going"]>;
type Side = "away" | "home";
const SIDES = ["away", "home"] as const;

const playerUrl = (college: boolean, pid: number) =>
	helpers.leagueUrl(college ? ["player", pid, "college"] : ["player", pid]);

const TeamEnd = ({
	college,
	gid,
	record,
	side,
	t,
}: {
	college: boolean;
	gid: number;
	record: string | undefined;
	side: Side;
	t: Board[Side];
}) => {
	const { colorsOf, teamOf } = useBookTeams();
	const rank = useSchoolRank(college ? t.tid : undefined);
	const i = side === "home" ? 0 : 1;
	const pts = useLivePts(gid);
	const goingIn = useLiveGoingIn(gid);
	return (
		<MatchTeam
			colors={colorsOf(t.tid)}
			home={side === "home"}
			href={teamUrl(t.tid, t.abbrev)}
			logo={teamOf(t.tid)?.imgURL}
			name={t.name}
			pts={pts?.[i]}
			rank={rank}
			region={t.region}
		>
			<b>{goingIn?.records?.[i] ?? record}</b>
		</MatchTeam>
	);
};

const When = ({ gid, going }: { gid: number; going: Going }) => {
	const live = useLiveGame(gid);
	const { date, tip } = going;
	return live ? (
		<>
			<span className="hub-match-tag hub-match-tag-live">
				{statusLines(live).join(" ")}
			</span>
			<Excitement gid={gid} />
		</>
	) : (
		<>
			{tip === undefined ? null : (
				<span className="hub-match-when">{formatTip(tip)} ET</span>
			)}
			{date === undefined ? null : <small>{formatGameDate(date)}</small>}
		</>
	);
};

// Its two teams, and under them each one's best man: how he's doing in it once
// it's being played, else his season.
const Matchup = ({
	board,
	college,
	gid,
	going,
	season,
}: Pick<Props, "college" | "gid" | "season"> & {
	board: Board;
	going: Going;
}) => {
	const leaders = useLiveFacts(gid, bothLeaders);
	const manOf = (i: 0 | 1): MatchMan | undefined => {
		const leader = leaders?.[i][0];
		if (leader) {
			return {
				pid: leader.pid,
				name: leader.name,
				cols: leaderCols(leader).slice(0, 3),
			};
		}
		const man = going.men[i];
		return (
			man && {
				pid: man.pid,
				name: man.name,
				cols: man.averages ? averageCols(man.averages) : [],
			}
		);
	};
	const end = (side: Side) => (
		<TeamEnd
			college={college}
			gid={gid}
			record={going.records[side === "home" ? 0 : 1]}
			side={side}
			t={board[side]}
		/>
	);
	return (
		<div className="hub-game">
			<Match
				mid={<When gid={gid} going={going} />}
				teams={[end("away"), end("home")]}
			/>
			<MatchMen
				hrefOf={(pid) => playerUrl(college, pid)}
				men={[manOf(0), manOf(1)]}
				season={season}
				tids={[board.home.tid, board.away.tid]}
			/>
		</div>
	);
};

// (A side's price under its end, what it is between the two.)
const MainLines = ({
	offers,
	slip,
}: {
	offers: ReturnType<typeof gameOffers>;
	slip: BetSlip;
}) => (
	<div className="sb-lines">
		{(
			[
				["spread", "Spread"],
				["moneyline", "Moneyline"],
				["total", "Total"],
			] as const
		).map(([key, label]) => (
			<div key={key}>
				<PriceCell offer={offers.away[key]} slip={slip} />
				<span>{label}</span>
				<PriceCell offer={offers.home[key]} slip={slip} />
			</div>
		))}
	</div>
);

const Prop = ({
	children,
	prop,
	slip,
}: {
	children: ReactNode;
	prop: PropOffers;
	slip: BetSlip;
}) => (
	<div className="sb-row">
		{children}
		{prop.offers.map((offer, i) => (
			<PriceCell key={i} offer={offer} slip={slip} />
		))}
	</div>
);

const Now = ({ now }: { now: number | undefined }) =>
	now === undefined ? null : (
		<span className="sb-bar-now" title="So far">
			{now}
		</span>
	);

const PropColumn = ({
	college,
	heads,
	players,
	rows,
	season,
	slip,
	t,
}: {
	college: boolean;
	heads: readonly [string, string];
	players: boolean;
	rows: PropOffers[];
	season: number;
	slip: BetSlip;
	t: Board[Side];
}) => {
	const barStyle = useBarStyle();
	if (rows.length === 0) {
		return null;
	}
	return (
		<section className="sb-props">
			<div className="sb-props-head">
				<TeamLogo size={20} tid={t.tid} />
				<b>{college ? t.region : t.name}</b>
				<span>{heads[0]}</span>
				<span>{heads[1]}</span>
			</div>
			{rows.map((prop) => (
				<Prop key={prop.key} prop={prop} slip={slip}>
					{players && prop.pid !== undefined ? (
						<TeamBar
							className="sb-bar-player"
							href={playerUrl(college, prop.pid)}
							name={prop.name}
							pid={prop.pid}
							season={season}
							tid={t.tid}
						>
							<Now now={prop.now} />
						</TeamBar>
					) : (
						<div className="sb-bar" style={barStyle(t.tid)}>
							<span className="sb-bar-words">
								<span className="sb-bar-name">{prop.name}</span>
							</span>
							<Now now={prop.now} />
						</div>
					)}
				</Prop>
			))}
		</section>
	);
};

// Every price on it.
const pricesOf = (gid: number, board: Board) => ({
	lines: gameOffers({
		...board.main,
		away: board.away,
		gid,
		home: board.home,
		suspended: board.suspended,
	}),
	props: gamePropOffers(board),
});
const allOffers = ({ lines, props }: ReturnType<typeof pricesOf>) =>
	offersOf([
		Object.values(lines.away),
		Object.values(lines.home),
		[props.overtime],
		...SIDES.flatMap((side) =>
			[
				...Object.values(props[side].stats).flat(),
				...props[side].milestones,
				...props[side].team,
			].map(({ offers }) => offers),
		),
	]);

const Game = ({
	board,
	college,
	gid,
	going,
	lines,
	props,
	season,
	slip,
}: Pick<Props, "college" | "gid" | "season"> &
	ReturnType<typeof pricesOf> & {
		board: Board;
		going: Going;
		slip: BetSlip;
	}) => {
	const tabs = [
		...PLAYER_PROPS.filter(({ key }) =>
			SIDES.some((side) => props[side].stats[key]!.length > 0),
		).map(({ key, label, long }) => ({ key, text: label, title: long })),
		{
			key: "milestones",
			text: "Doubles",
			title: "Double-Doubles and Triple-Doubles",
		},
		{ key: "team", text: "Team", title: "Team totals and overtime" },
	];
	const [picked, setPicked] = useState("pts");
	const tab = tabs.some(({ key }) => key === picked) ? picked : tabs[0]!.key;
	const column = (side: Side) => {
		const { milestones, stats, team } = props[side];
		return (
			<PropColumn
				key={side}
				college={college}
				heads={tab === "milestones" ? ["Double", "Triple"] : ["Over", "Under"]}
				players={tab !== "team"}
				rows={
					tab === "team"
						? team
						: tab === "milestones"
							? milestones
							: stats[tab]!
				}
				season={season}
				slip={slip}
				t={board[side]}
			/>
		);
	};

	return (
		<>
			<div className="sb-matchup">
				<Matchup
					board={board}
					college={college}
					gid={gid}
					going={going}
					season={season}
				/>
				{board.main ? <MainLines offers={lines} slip={slip} /> : null}
			</div>
			<BookTabs tab={tab} tabs={tabs} onPick={({ key }) => setPicked(key)} />
			<div className="sb-prop-columns">{SIDES.map(column)}</div>
			{tab === "team" && board.overtime !== undefined ? (
				<div className="sb-row sb-overtime">
					<b>Goes to overtime</b>
					<PriceCell offer={props.overtime} slip={slip} />
				</div>
			) : null}
		</>
	);
};

export const BookLoading = () => (
	<div className="sb-loading">
		<span
			className="spinner-border spinner-border-sm"
			role="status"
			aria-label="Loading"
		/>
	</div>
);

// Its board as it is now: while it's being played, its live lines.
export const useGameNow = ({
	board,
	gid,
	going,
}: Pick<Props, "board" | "gid" | "going">) => {
	const live = useLiveBoard(gid, board);
	return {
		board: live.board ?? board,
		going: live.board?.going ?? going,
		live: live.live,
	};
};

export const GameBook = ({
	college,
	gid,
	head,
	now: { board, going, live },
	overPage = false,
	season,
	wallet,
}: Props & {
	// Over it all, beside the slip.
	head?: ReactNode;
	now: ReturnType<typeof useGameNow>;
	// In the pop-up.
	overPage?: boolean;
}) => {
	const shown = board && going ? { board, going } : undefined;
	const prices = shown && pricesOf(gid, shown.board);
	const slip = useBetSlip({
		canBet: wallet.canBet,
		offers: prices ? allOffers(prices) : offersOf([]),
		// (Its lines on their way, it's no page to say a pick is gone.)
		page: prices ? `game-${gid}` : "",
		tid: wallet.tid,
	});
	const { picture, up } = useBookPicture({ gid, overPage });
	return (
		<BookTeams.Provider value={going?.schools}>
			<BookPage picture={picture} slip={slip} wallet={wallet} watching={up}>
				{head}
				{shown && prices ? (
					<Game
						{...shown}
						{...prices}
						college={college}
						gid={gid}
						season={season}
						slip={slip}
					/>
				) : live ? (
					// (Being played, its lines are on their way.)
					<BookLoading />
				) : (
					<div className="sb-none">No lines on this game</div>
				)}
			</BookPage>
		</BookTeams.Provider>
	);
};
