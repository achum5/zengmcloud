import clsx from "clsx";
import { useState, type ReactNode } from "react";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { formatTip } from "../../../common/tipTimes.ts";
import type { View } from "../../../common/types.ts";
import { Excitement } from "../Excitement.tsx";
import { PicLogo, Picture } from "../LeagueHub/FrontPage.tsx";
import { useBetSlip, type BetSlip } from "./betSlip.ts";
import { BookPage, BookTabs } from "./BookPage.tsx";
import {
	BookTeams,
	TeamBar,
	TeamLogo,
	useBarStyle,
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

const Half = ({
	college,
	gid,
	man,
	record,
	season,
	side,
	t,
}: {
	college: boolean;
	gid: number;
	man: Going["men"][number];
	record: string | undefined;
	season: number;
	side: Side;
	t: Board[Side];
}) => {
	const barStyle = useBarStyle();
	const { teamOf } = useBookTeams();
	const i = side === "home" ? 0 : 1;
	const pts = useLivePts(gid);
	const goingIn = useLiveGoingIn(gid);
	return (
		<div
			className={clsx("hub-game-half", side === "home" && "hub-game-home")}
			style={barStyle(t.tid)}
		>
			<PicLogo url={teamOf(t.tid)?.imgURL} />
			{man ? (
				<a
					className="hub-pic-man"
					href={helpers.leagueUrl(
						college ? ["player", man.pid, "college"] : ["player", man.pid],
					)}
					title={man.name}
				>
					<Picture pid={man.pid} season={season} tid={t.tid} />
				</a>
			) : (
				<span className="hub-game-logo">
					<TeamLogo size={56} tid={t.tid} />
				</span>
			)}
			<a
				className="hub-game-words"
				href={helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`])}
			>
				<span className="hub-game-region">{t.region}</span>
				<span
					className={clsx("hub-game-name", {
						"hub-game-name-long": t.name.length >= 8,
						"hub-game-name-xlong": t.name.length >= 11,
					})}
				>
					{t.name}
				</span>
				{pts ? <span className="hub-game-pts">{pts[i]}</span> : null}
				<span className="hub-game-record">
					<b>{goingIn?.records?.[i] ?? record}</b>
				</span>
			</a>
		</div>
	);
};

const When = ({ gid, going }: { gid: number; going: Going }) => {
	const live = useLiveGame(gid);
	const { date, tip } = going;
	if (live) {
		return (
			<span className="hub-game-mid sb-game-live">
				{statusLines(live).join(" ")}
				<Excitement gid={gid} />
			</span>
		);
	}
	return tip === undefined && date === undefined ? null : (
		<span className="hub-game-mid hub-game-tip">
			{tip === undefined ? null : <span>{formatTip(tip)} ET</span>}
			{date === undefined ? null : <small>{formatGameDate(date)}</small>}
		</span>
	);
};

// (A side's price under its half, what it is between the two.)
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
							href={helpers.leagueUrl(
								college
									? ["player", prop.pid, "college"]
									: ["player", prop.pid],
							)}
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

const Game = ({
	board,
	college,
	gid,
	going,
	head,
	season,
	wallet,
}: Props & { board: Board; going: Going; head: ReactNode }) => {
	const lines = gameOffers({
		...board.main,
		away: board.away,
		gid,
		home: board.home,
		suspended: board.suspended,
	});
	const props = gamePropOffers(board);
	const slip = useBetSlip({
		canBet: wallet.canBet,
		offers: offersOf([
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
		]),
		page: `game-${gid}`,
		tid: wallet.tid,
	});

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
		<BookPage slip={slip} wallet={wallet}>
			{head}
			<div className="sb-matchup">
				<div className="hub-game-band">
					{SIDES.map((side) => (
						<Half
							key={side}
							college={college}
							gid={gid}
							man={going.men[side === "home" ? 0 : 1]}
							record={going.records[side === "home" ? 0 : 1]}
							season={season}
							side={side}
							t={board[side]}
						/>
					))}
					<When gid={gid} going={going} />
				</div>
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
		</BookPage>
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
	head,
	now: { board, going, live },
	...props
}: Props & {
	// Over it all, beside the slip.
	head?: ReactNode;
	now: ReturnType<typeof useGameNow>;
}) => {
	if (!board || !going) {
		return (
			<div className="sb">
				{head}
				{/* (Being played, its lines are on their way.) */}
				{live ? (
					<BookLoading />
				) : (
					<div className="sb-none">No lines on this game</div>
				)}
			</div>
		);
	}
	return (
		<BookTeams.Provider value={going.schools}>
			<Game {...props} board={board} going={going} head={head} />
		</BookTeams.Provider>
	);
};
