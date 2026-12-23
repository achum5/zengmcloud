import { useEffect, useMemo, useState } from "react";
import { addDays, formatGameDate } from "../../common/calendarDates.ts";
import { PHASE } from "../../common/constants.ts";
import {
	SPORTSBOOK_TABS,
	type SportsbookTab,
} from "../../common/sportsbook.ts";
import type { View } from "../../common/types.ts";
import type { LiveLine } from "../../worker/core/sportsbook/liveGames.ts";
import {
	Bankroll,
	BetList,
	LeagueBets,
} from "../components/Sportsbook/Bets.tsx";
import { useBetSlip, type BetSlip } from "../components/Sportsbook/betSlip.ts";
import { BookPage, BookTabs } from "../components/Sportsbook/BookPage.tsx";
import {
	BookTeams,
	bookUrl,
	useBookTeams,
} from "../components/Sportsbook/bookTeams.tsx";
import { GameLines, type Game } from "../components/Sportsbook/GameLines.tsx";
import { SeriesLines } from "../components/Sportsbook/SeriesLines.tsx";
import { MarketBlock } from "../components/Sportsbook/MarketBlock.tsx";
import {
	awardSections,
	futuresMarkets,
	gameOffers,
	offersOf,
	seriesOffers,
	TAB_NAMES,
} from "../components/Sportsbook/offers.ts";
import { useLiveLines } from "../hooks/useLiveOdds.ts";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { toWorker } from "../util/toWorker.ts";

// THE SPORTSBOOK: the games to come (and on), the season's futures and awards,
// and what's been bet on them.

type Props = View<"sportsbook">;

const None = ({ text }: { text: string }) => (
	<div className="sb-none">{text}</div>
);

const Games = ({
	college,
	games,
	slip,
}: {
	college: boolean;
	games: { game: Game; offers: ReturnType<typeof gameOffers> }[];
	slip: BetSlip;
}) => {
	const first = games.find(({ game }) => !isLive(game))?.game;
	if (games.length === 0) {
		return <None text="No games to bet on right now" />;
	}
	const dayLabel = ({ date, day }: Game) => {
		if (!first || day === first.day) {
			return "Today";
		}
		if (date !== undefined && first.date !== undefined) {
			return date === addDays(first.date, 1)
				? "Tomorrow"
				: formatGameDate(date);
		}
		return day === first.day + 1 ? "Tomorrow" : `Day ${day}`;
	};
	const groups = new Map<string, typeof games>();
	for (const row of games) {
		const label = isLive(row.game) ? "Live" : dayLabel(row.game);
		groups.set(label, [...(groups.get(label) ?? []), row]);
	}
	// (What's on now, first.)
	return [...groups]
		.sort(([a], [b]) => Number(b === "Live") - Number(a === "Live"))
		.map(([label, rows]) => (
			<section key={label}>
				<h2 className="sb-title">{label}</h2>
				<div className="sb-games">
					{rows.map(({ game, offers }) => (
						<GameLines
							key={game.gid}
							college={college}
							game={game}
							live={isLive(game)}
							offers={offers}
							slip={slip}
						/>
					))}
				</div>
			</section>
		));
};

const Series = ({
	board,
	series,
	slip,
}: {
	board: Props["board"];
	series: {
		series: Props["board"]["series"][number];
		offers: ReturnType<typeof seriesOffers>;
	}[];
	slip: BetSlip;
}) =>
	series.length === 0 ? (
		<None
			text={
				board.seriesHeld
					? "Off the board while a game is live"
					: "No series to bet on right now"
			}
		/>
	) : (
		<>
			<h2 className="sb-title">
				{helpers.upperCaseFirstLetter(board.seriesRound)}
			</h2>
			<div className="sb-games">
				{series.map(({ offers, series }) => (
					<SeriesLines
						key={series.tids.join("-")}
						offers={offers}
						series={series}
						slip={slip}
					/>
				))}
			</div>
		</>
	);

const isIn = ({ away, home }: Game, tid: number) =>
	away.tid === tid || home.tid === tid;

const isLive = (game: Game) => "live" in game;

const Futures = ({
	board,
	college,
	markets,
	season,
	slip,
	tid,
}: {
	board: Props["board"];
	college: boolean;
	markets: ReturnType<typeof futuresMarkets>;
	season: number;
	slip: BetSlip;
	tid: number;
}) => {
	// The college book's conferences, one at a time (your school's first): there
	// are about 30.
	const confs = board.confNames
		? Object.entries(board.confNames)
				.map(([cid, name]) => ({ cid: Number(cid), name }))
				.filter(
					({ cid }) =>
						board.conferences.some((conf) => conf.cid === cid) ||
						board.divisions.some((div) => div.did === cid),
				)
				.sort((a, b) => a.name.localeCompare(b.name))
		: undefined;
	const [picked, setPicked] = useState<number>();
	const own = board.teamInfo?.[tid]?.cid;
	const cid = [picked, own, confs?.[0]?.cid].find((id) =>
		confs?.some((conf) => conf.cid === id),
	);
	const conferences = markets.conferences.filter(
		(conf) => !confs || conf.cid === cid,
	);
	const divisions = markets.divisions.filter(
		(div) => !confs || div.did === cid,
	);
	const block = { college, season, slip };

	if (board.liveHold) {
		return <None text="Off the board while a game is live" />;
	}
	if (
		markets.title.rows.length === 0 &&
		markets.conferences.length === 0 &&
		markets.wins.rows.length === 0
	) {
		return (
			<None
				text={
					college
						? "Futures open when the college season starts"
						: "No futures right now"
				}
			/>
		);
	}
	return (
		<>
			<MarketBlock {...block} limit={12} market={markets.title} wide />
			<MarketBlock {...block} limit={12} market={markets.finalFour} wide />
			{confs && confs.length > 0 ? (
				<select
					className="form-select w-auto mb-3"
					aria-label="Conference"
					value={cid}
					onChange={(event) => setPicked(Number(event.target.value))}
				>
					{confs.map((conf) => (
						<option key={conf.cid} value={conf.cid}>
							{conf.name}
						</option>
					))}
				</select>
			) : null}
			<div className="sb-markets">
				{conferences.map(({ cid, market }) => (
					<MarketBlock key={cid} {...block} limit={6} market={market} />
				))}
				{confs
					? divisions.map(({ did, market }) => (
							<MarketBlock key={did} {...block} limit={6} market={market} />
						))
					: null}
			</div>
			{confs ? null : (
				<div className="sb-markets sb-markets-3">
					{divisions.map(({ did, market }) => (
						<MarketBlock key={did} {...block} limit={6} market={market} />
					))}
				</div>
			)}
			<MarketBlock {...block} limit={12} market={markets.wins} wide />
		</>
	);
};

const Awards = ({
	board,
	college,
	phase,
	season,
	sections,
	slip,
}: {
	board: Props["board"];
	college: boolean;
	phase: number;
	season: number;
	sections: ReturnType<typeof awardSections>;
	slip: BetSlip;
}) => {
	if (board.liveHold) {
		return <None text="Off the board while a game is live" />;
	}
	if (sections.length === 0) {
		return (
			<None
				text={
					phase >= PHASE.PLAYOFFS
						? "Closed when the regular season ended"
						: "No awards to bet on yet"
				}
			/>
		);
	}
	const block = { college, season, slip };
	return sections.map(({ markets, title }) => (
		<section key={title}>
			<h2 className="sb-title">{title}</h2>
			{markets.length === 1 ? (
				// (The one market it has: under its own name already.)
				<MarketBlock {...block} limit={12} market={markets[0]!} untitled wide />
			) : (
				<div className="sb-markets sb-markets-3">
					{markets.map((market) => (
						<MarketBlock
							key={market.key}
							{...block}
							limit={5}
							market={market}
						/>
					))}
				</div>
			)}
		</section>
	));
};

const Book = ({
	balances,
	board,
	college,
	gameLinks,
	leagueBets,
	live,
	phase,
	season,
	tab,
	wallet,
}: Props & { live: LiveLine[] }) => {
	const { teamOf } = useBookTeams();
	const abbrevOf = (tid: number) => teamOf(tid)?.abbrev ?? "???";

	const games = useMemo(
		() =>
			[...live, ...board.games]
				.map((game) => ({ game, offers: gameOffers(game) }))
				// (Yours first, then as they tip. College's come the biggest first,
				// with no times, and the ones on now the most exciting first.)
				.sort(
					({ game: a }, { game: b }) =>
						a.day - b.day ||
						Number(isIn(b, wallet.tid)) - Number(isIn(a, wallet.tid)) ||
						(isLive(a) ? 0 : (a.tip ?? 0) - (b.tip ?? 0)),
				),
		[board, live, wallet.tid],
	);
	const series = board.series
		.map((series) => ({ series, offers: seriesOffers(series, season) }))
		// (Yours first.)
		.sort(
			(a, b) =>
				Number(b.series.tids.includes(wallet.tid)) -
				Number(a.series.tids.includes(wallet.tid)),
		);
	const futures = futuresMarkets(board, { abbrevOf, college, season });
	const awards = awardSections(board, season);
	const slip = useBetSlip({
		canBet: wallet.canBet,
		offers: offersOf([
			...games.flatMap(({ offers }) => [
				Object.values(offers.away),
				Object.values(offers.home),
			]),
			...series.flatMap(({ offers }) =>
				[offers.away, offers.home].map(({ exact, games, spread, winner }) => [
					spread,
					games,
					winner,
					...exact.values(),
				]),
			),
			...[
				futures.title,
				futures.finalFour,
				futures.wins,
				...futures.conferences.map(({ market }) => market),
				...futures.divisions.map(({ market }) => market),
				...awards.flatMap(({ markets }) => markets),
			].flatMap(({ rows }) => rows.map(({ offers }) => offers)),
		]),
		page: "book",
		sizes: {
			allStarRosterSize: board.allStarRosterSize,
			allRookieSpots: board.allRookieSpots,
		},
		tid: wallet.tid,
	});

	const tabs = SPORTSBOOK_TABS.filter(
		(key) =>
			(wallet.canBet || key !== "mybets") &&
			(key !== "series" ||
				tab === key ||
				board.seriesHeld ||
				series.length > 0),
	).map((key) => ({
		key,
		text: TAB_NAMES[key],
		count: key === "mybets" ? wallet.bets.length : 0,
		// (Each its own page: back, and a reload, go to the one it was on.)
		href:
			key === "games"
				? bookUrl(college)
				: helpers.leagueUrl(
						college
							? ["sportsbook", "college", "tab", key]
							: ["sportsbook", "tab", key],
					),
	}));

	return (
		<BookPage slip={slip} wallet={wallet}>
			<Bankroll balances={balances} wallet={wallet} />
			<BookTabs<SportsbookTab>
				tab={tab}
				tabs={tabs}
				onPick={({ href }) => {
					void realtimeUpdate([], href);
				}}
			/>
			{tab === "games" ? (
				<Games college={college} games={games} slip={slip} />
			) : tab === "series" ? (
				<Series board={board} series={series} slip={slip} />
			) : tab === "futures" ? (
				<Futures
					board={board}
					college={college}
					markets={futures}
					season={season}
					slip={slip}
					tid={wallet.tid}
				/>
			) : tab === "awards" ? (
				<Awards
					board={board}
					college={college}
					phase={phase}
					season={season}
					sections={awards}
					slip={slip}
				/>
			) : tab === "leaguebets" ? (
				<LeagueBets leagueBets={leagueBets} links={gameLinks} />
			) : (
				<>
					<h2 className="sb-title">Open</h2>
					{wallet.bets.length > 0 ? (
						<BetList bets={wallet.bets} links={gameLinks} />
					) : (
						<None text="No open bets" />
					)}
					{wallet.history.length > 0 ? (
						<>
							<h2 className="sb-title">Settled</h2>
							<BetList bets={wallet.history} links={gameLinks} />
						</>
					) : null}
				</>
			)}
		</BookPage>
	);
};

const Sportsbook = (props: Props) => {
	useTitleBar({ title: "Sportsbook" });

	// Any bet whose outcome is known but that a missed hook didn't settle (this
	// device was offline when a phase change decided an award). A worker call of
	// its own, not a part of the page's load, so what it pays reaches a synced
	// room (see worker/api/index.ts sportsbookSettle).
	useEffect(() => {
		void toWorker("main", "sportsbookSettle", undefined);
	}, []);

	const { board, college } = props;
	const live = useLiveLines(college, board);
	const teamInfo = useMemo(
		() =>
			live.reduce(
				(info, { schools }) => ({ ...info, ...schools }),
				board.teamInfo,
			),
		[board, live],
	);

	return (
		<BookTeams.Provider value={teamInfo}>
			<Book {...props} live={live} />
		</BookTeams.Provider>
	);
};

export default Sportsbook;
