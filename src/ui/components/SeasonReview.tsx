import { useEffect, useState, type ReactNode } from "react";
import { LeagueWord } from "./LeagueWord.tsx";
import { toWorker } from "../util/toWorker.ts";
import { helpers } from "../util/helpers.ts";
import {
	StoryFace as Face,
	StoryLogo as Logo,
	StoryPlayer,
	type StorySlide as Slide,
} from "./StoryPlayer.tsx";
import { PlayCourt, playTitle } from "./LeagueHub/FrontPage.tsx";
import type {
	ReviewPlay,
	ReviewPlayer,
	ReviewStat,
	ReviewTeam,
	SeasonReview as Review,
} from "../../worker/util/seasonReview.ts";

// THE SEASON IN REVIEW: a finished season a slide at a time, tapped through
// like a story (StoryPlayer.tsx) - the champions and their run, the title
// game in 3D, the awards and their voting, the standings, the playoffs, the
// leaders, the best games, the streaks, the rookies, the breakouts, the
// moves, the injuries, the plays of the year in 3D, your season, and who
// retired. Opened from the Season Summary.

const record = (t: ReviewTeam) =>
	helpers.formatRecord({ won: t.won, lost: t.lost, tied: t.tied, otl: t.otl });

const Stats = ({ p }: { p: ReviewPlayer }) => (
	<div className="sr-stats">
		{p.stats.map((stat) => (
			<div key={stat.label}>
				<b>{stat.value}</b>
				<span>{stat.label}</span>
			</div>
		))}
	</div>
);

const PlayerLink = ({ p }: { p: { pid: number; name: string } }) => (
	<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
);

// A line of stats, inline: "31.2 PTS · 8.1 REB · 6.0 AST".
const statText = (stats: ReviewStat[]) =>
	stats.map((stat) => `${stat.value} ${stat.label}`).join(" · ");

// A row: his face (or his team's logo), what it's about, and its number.
const Row = ({
	season,
	pid,
	team,
	label,
	main,
	value,
	unit,
}: {
	season: number;
	pid?: number;
	team?: ReviewTeam;
	label?: ReactNode;
	main: ReactNode;
	value?: ReactNode;
	unit?: string;
}) => (
	<div className={team && pid === undefined ? "sr-row sr-row-team" : "sr-row"}>
		{pid !== undefined ? (
			<Face pid={pid} season={season} className="sr-face-row" />
		) : team ? (
			<Logo team={team} className="sr-row-logo" />
		) : (
			<span />
		)}
		<div className="sr-row-main">
			{label ? <div className="sr-row-label">{label}</div> : null}
			<div className="sr-row-name">{main}</div>
		</div>
		{value !== undefined ? (
			<div className="sr-row-value">
				<b>{value}</b>
				{unit ? <span>{unit}</span> : null}
			</div>
		) : (
			<span />
		)}
	</div>
);

const periodText = (p: ReviewPlay) =>
	p.period <= p.numPeriods
		? helpers.ordinal(p.period)
		: p.period - p.numPeriods === 1
			? "OT"
			: `${p.period - p.numPeriods}OT`;
const clockText = (s: number) => {
	const m = Math.floor(s / 60);
	const sec = Math.floor(s - m * 60);
	return `${m}:${String(sec).padStart(2, "0")}`;
};

// A play of the year on the 3D court: what it was, and the play itself.
// (The court takes its own taps: see StoryPlayer's sr-own.)
const PlaySlideBody = ({
	kicker,
	play,
}: {
	kicker: string;
	play: ReviewPlay;
}) => {
	const [home, away] = play.abbrevs;
	return (
		<div className="sr-top">
			<div className="sr-kicker">{kicker}</div>
			<div className="sr-play-title">{playTitle(play)}</div>
			<div className="sr-line sr-play-sub">
				{away} {play.score[1]}, {home} {play.score[0]} · {periodText(play)}{" "}
				{clockText(play.clock)}
				{play.ast ? ` · from ${play.ast}` : ""}
				{play.playoffs ? " · Playoffs" : ""}
			</div>
			<div className="sr-clip sr-own">
				<PlayCourt play={play} />
			</div>
		</div>
	);
};

// How many plays of the year get a slide of their own.
const NUM_PLAY_SLIDES = 5;

const buildSlides = (review: Review, onClose: () => void) => {
	const { season } = review;
	const slides: Slide[] = [];
	const champ = review.champion;
	const bg = champ?.colors;

	slides.push({
		key: "cover",
		colors: bg,
		body: (
			<div className="sr-center">
				{champ ? <Logo team={champ} className="sr-cover-logo" /> : null}
				<div className="sr-kicker">Season in review</div>
				<div className="sr-huge">{season}</div>
				<div className="sr-hint">Tap to start</div>
			</div>
		),
	});

	if (champ) {
		slides.push({
			key: "champ",
			colors: champ.colors,
			body: (
				<div className="sr-center">
					<div className="sr-kicker">Champions</div>
					<Logo team={champ} className="sr-big-logo" />
					<div className="sr-title">
						{champ.region} {champ.name}
					</div>
					<div className="sr-line">
						{record(champ)}
						{champ.seed !== undefined ? ` · No. ${champ.seed} seed` : ""}
					</div>
					{champ.path.length > 0 ? (
						<div className="sr-path">
							{champ.path.map((s) => (
								<div key={s.round} className="sr-path-row">
									<span className="sr-path-round">
										{helpers.upperCaseFirstLetter(s.round)}
									</span>
									<Logo team={s.opp} className="sr-path-logo" />
									<span className="sr-path-opp">{s.opp.abbrev}</span>
									<b>
										{s.won}-{s.lost}
									</b>
								</div>
							))}
						</div>
					) : null}
				</div>
			),
		});
		const clinch = champ.clinch[0];
		if (clinch) {
			slides.push({
				key: "clinch",
				colors: champ.colors,
				body: <PlaySlideBody kicker="The title game" play={clinch} />,
			});
		}
	}

	const playerSlide = (
		key: string,
		kicker: string,
		p: ReviewPlayer,
		note?: string,
		ballot: Review["awards"][number]["ballot"] = [],
	): Slide => ({
		key,
		colors: p.colors ?? bg,
		body: (
			<div className="sr-center">
				<div className="sr-kicker">{kicker}</div>
				<Face pid={p.pid} season={season} className="sr-face" />
				<div className="sr-title">
					<PlayerLink p={p} />
				</div>
				<div className="sr-line">{p.abbrev}</div>
				<Stats p={p} />
				{note ? <div className="sr-note">{note}</div> : null}
				{ballot.length > 0 ? (
					<ol className="sr-ballot" start={2}>
						{ballot.map((other) => (
							<li key={other.pid}>
								<PlayerLink p={other} /> <span>{other.abbrev}</span>
							</li>
						))}
					</ol>
				) : null}
			</div>
		),
	});

	// The MVPs get a slide of their own, finals first; the rest four at a time.
	const big = review.awards.filter((award) => award.big);
	const regular = big.filter((award) => award.note === "Per game");
	for (const award of [
		...big.filter((award) => !regular.includes(award)),
		...regular,
	]) {
		slides.push(
			playerSlide(
				award.name,
				award.name,
				award.player,
				award.note,
				award.ballot,
			),
		);
	}
	const rest = review.awards.filter((award) => !big.includes(award));
	for (let i = 0; i < rest.length; i += 4) {
		const group = rest.slice(i, i + 4);
		slides.push({
			key: `awards${i}`,
			colors: bg,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">The awards</div>
					<div className="sr-grid">
						{group.map((award) => (
							<div key={award.name} className="sr-cell">
								<Face
									pid={award.player.pid}
									season={season}
									className="sr-face-sm"
								/>
								<div className="sr-cell-award">{award.name}</div>
								<div className="sr-cell-name">
									<PlayerLink p={award.player} />
								</div>
								<div className="sr-cell-team">
									{award.player.abbrev}
									{award.ballot[0] ? (
										<>
											{" "}
											· 2nd: <PlayerLink p={award.ballot[0]} />
										</>
									) : null}
								</div>
							</div>
						))}
					</div>
				</div>
			),
		});
	}

	const { standings } = review;
	if (standings.best.length > 0) {
		slides.push({
			key: "standings",
			colors: standings.best[0]!.colors,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">The standings</div>
					<div className="sr-rows sr-rows-tight">
						<div className="sr-section">Best records</div>
						{standings.best.map((t) => (
							<Row
								key={t.tid}
								season={season}
								team={t}
								main={`${t.region} ${t.name}`}
								value={record(t)}
							/>
						))}
						{standings.risers.length > 0 ? (
							<div className="sr-section">Most improved</div>
						) : null}
						{standings.risers.map(({ team, before }) => (
							<Row
								key={team.tid}
								season={season}
								team={team}
								label={`${record(before)} last season`}
								main={`${team.region} ${team.name}`}
								value={record(team)}
							/>
						))}
						{standings.fallers.length > 0 ? (
							<div className="sr-section">Fell off</div>
						) : null}
						{standings.fallers.map(({ team, before }) => (
							<Row
								key={team.tid}
								season={season}
								team={team}
								label={`${record(before)} last season`}
								main={`${team.region} ${team.name}`}
								value={record(team)}
							/>
						))}
						{standings.worst ? (
							<>
								<div className="sr-section">Worst record</div>
								<Row
									season={season}
									team={standings.worst}
									main={`${standings.worst.region} ${standings.worst.name}`}
									value={record(standings.worst)}
								/>
							</>
						) : null}
					</div>
				</div>
			),
		});
	}

	const po = review.playoffs;
	if (po) {
		slides.push({
			key: "playoffs",
			colors: bg,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">The playoffs</div>
					<div className="sr-rows">
						<div className="sr-line sr-center-line">
							{po.series} series · {po.sweeps}{" "}
							{po.sweeps === 1 ? "sweep" : "sweeps"} · {po.deciders} went the
							distance
						</div>
						{po.upsets.length > 0 ? (
							<div className="sr-section">
								{po.upsets.length === 1 ? "Upset" : "Upsets"}
							</div>
						) : null}
						{po.upsets.map((u) => (
							<Row
								key={`${u.round}${u.winner.tid}`}
								season={season}
								team={u.winner}
								label={helpers.upperCaseFirstLetter(u.round)}
								main={`${u.winner.abbrev} over ${u.loser.abbrev}`}
								value={`${u.won}-${u.lost}`}
								unit={`${record(u.winner)} vs ${record(u.loser)}`}
							/>
						))}
					</div>
				</div>
			),
		});
	}

	if (review.leaders.length > 0) {
		slides.push({
			key: "leaders",
			colors: bg,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">
						<LeagueWord college={false} /> leaders
					</div>
					<div className="sr-rows sr-rows-tight">
						{review.leaders.map((row) => (
							<Row
								key={row.label}
								season={season}
								pid={row.player.pid}
								label={row.label}
								main={
									<>
										<PlayerLink p={row.player} />{" "}
										<span>{row.player.abbrev}</span>
									</>
								}
								value={row.value}
								unit="per game"
							/>
						))}
					</div>
				</div>
			),
		});
	}

	if (review.bestGames.length > 0) {
		slides.push({
			key: "games",
			colors: review.bestGames[0]!.colors ?? bg,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">Best games</div>
					<div className="sr-rows">
						{review.bestGames.map((game, i) => (
							<Row
								key={i}
								season={season}
								pid={game.pid}
								label={`${game.abbrev} vs ${game.opp} · ${game.result}${game.playoffs ? " · Playoffs" : ""}`}
								main={<PlayerLink p={game} />}
								value={game.line[0]?.value}
								unit={statText(game.line.slice(1))}
							/>
						))}
					</div>
				</div>
			),
		});
	}

	const { streaks } = review;
	if (streaks.won || streaks.blowout || streaks.shootout) {
		slides.push({
			key: "streaks",
			colors: streaks.won?.team.colors ?? bg,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">Streaks and blowouts</div>
					<div className="sr-rows">
						{streaks.won ? (
							<Row
								season={season}
								team={streaks.won.team}
								label="Longest winning streak"
								main={`${streaks.won.team.region} ${streaks.won.team.name}`}
								value={streaks.won.n}
								unit="straight"
							/>
						) : null}
						{streaks.lost ? (
							<Row
								season={season}
								team={streaks.lost.team}
								label="Longest losing streak"
								main={`${streaks.lost.team.region} ${streaks.lost.team.name}`}
								value={streaks.lost.n}
								unit="straight"
							/>
						) : null}
						{streaks.blowout ? (
							<Row
								season={season}
								team={streaks.blowout.winner}
								label="Biggest win"
								main={`${streaks.blowout.winner.abbrev} over ${streaks.blowout.loser.abbrev}`}
								value={streaks.blowout.score}
							/>
						) : null}
						{streaks.shootout ? (
							<Row
								season={season}
								team={streaks.shootout.home}
								label="Most points"
								main={`${streaks.shootout.away.abbrev} at ${streaks.shootout.home.abbrev}`}
								value={streaks.shootout.score}
							/>
						) : null}
					</div>
				</div>
			),
		});
	}

	const peopleSlide = (
		key: string,
		kicker: string,
		rows: ReactNode,
		colors?: Slide["colors"],
	): Slide => ({
		key,
		colors: colors ?? bg,
		body: (
			<div className="sr-top">
				<div className="sr-kicker">{kicker}</div>
				<div className="sr-rows">{rows}</div>
			</div>
		),
	});

	if (review.rookies.length > 0) {
		slides.push(
			peopleSlide(
				"rookies",
				"The rookies",
				review.rookies.map((p) => (
					<Row
						key={p.pid}
						season={season}
						pid={p.pid}
						label={`${p.abbrev} · ${p.pick}`}
						main={<PlayerLink p={p} />}
						value={p.stats[0]?.value}
						unit={statText(p.stats.slice(1))}
					/>
				)),
				review.rookies[0]!.colors,
			),
		);
	}

	if (review.breakouts.length > 0) {
		slides.push(
			peopleSlide(
				"breakouts",
				"Breakouts",
				review.breakouts.map((p) => (
					<Row
						key={p.pid}
						season={season}
						pid={p.pid}
						label={`${p.abbrev} · ${p.before.toFixed(1)} last season`}
						main={<PlayerLink p={p} />}
						value={p.after.toFixed(1)}
						unit="PTS"
					/>
				)),
				review.breakouts[0]!.colors,
			),
		);
	}

	if (review.trades.length > 0 || review.signings.length > 0) {
		slides.push({
			key: "moves",
			colors: bg,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">The moves</div>
					<div className="sr-rows">
						{review.trades.length > 0 ? (
							<div className="sr-section">
								{review.trades.length === 1
									? "Biggest trade"
									: "Biggest trades"}
							</div>
						) : null}
						{review.trades.map((trade, i) => (
							<div key={i} className="sr-trade">
								{trade.teams.map((side) => (
									<div key={side.team.tid} className="sr-trade-side">
										<Logo team={side.team} className="sr-row-logo" />
										<div>
											<div className="sr-row-label">{side.team.abbrev} got</div>
											<div className="sr-trade-got">{side.got.join(", ")}</div>
										</div>
									</div>
								))}
							</div>
						))}
						{review.signings.length > 0 ? (
							<div className="sr-section">Biggest signings</div>
						) : null}
						{review.signings.map((p) => (
							<Row
								key={p.pid}
								season={season}
								pid={p.pid}
								label={`${p.abbrev} · through ${p.exp}`}
								main={<PlayerLink p={p} />}
								value={helpers.formatCurrency(p.amount / 1000, "M")}
								unit="a year"
							/>
						))}
					</div>
				</div>
			),
		});
	}

	if (review.injuries.length > 0) {
		slides.push(
			peopleSlide(
				"injuries",
				"Lost time",
				review.injuries.map((p) => (
					<Row
						key={p.pid}
						season={season}
						pid={p.pid}
						label={`${p.abbrev} · ${p.type}`}
						main={<PlayerLink p={p} />}
						value={p.games}
						unit="games"
					/>
				)),
				review.injuries[0]!.colors,
			),
		);
	}

	const plays = review.plays
		.filter((p) => !champ?.clinch.some((c) => c.gid === p.gid && c.i === p.i))
		.slice(0, NUM_PLAY_SLIDES);
	// (Counted down, the biggest last.)
	plays.reverse().forEach((play, k) => {
		slides.push({
			key: `play${play.gid}:${play.i}`,
			colors: play.colors ?? bg,
			body: (
				<PlaySlideBody
					kicker={`Plays of the year · No. ${plays.length - k}`}
					play={play}
				/>
			),
		});
	});

	const user = review.user;
	if (user) {
		slides.push({
			key: "user",
			colors: user.colors,
			body: (
				<div className="sr-center">
					<div className="sr-kicker">Your season</div>
					<Logo team={user} className="sr-big-logo" />
					<div className="sr-title">
						{user.region} {user.name}
					</div>
					<div className="sr-huge sr-record">{record(user)}</div>
					<div className="sr-line">
						{user.result}
						{user.seed !== undefined ? ` as the No. ${user.seed} seed` : ""}
					</div>
					{user.before || user.streak !== undefined ? (
						<div className="sr-note">
							{user.before ? `${record(user.before)} last season` : ""}
							{user.before && user.streak !== undefined ? " · " : ""}
							{user.streak !== undefined
								? `Won ${user.streak} straight at best`
								: ""}
						</div>
					) : null}
					{user.best ? (
						<div className="sr-best">
							<Row
								season={season}
								pid={user.best.pid}
								label="Best player"
								main={<PlayerLink p={user.best} />}
								value={user.best.ws.toFixed(1)}
								unit="WS"
							/>
						</div>
					) : null}
				</div>
			),
		});
	}

	if (review.retired.length > 0 || review.hallOfFame.length > 0) {
		slides.push({
			key: "retired",
			colors: review.retired[0]?.colors ?? bg,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">Farewell</div>
					<div className="sr-rows">
						{review.retired.map((p) => (
							<Row
								key={p.pid}
								season={season}
								pid={p.pid}
								label={`${p.from}-${p.to} · ${p.stats[0]?.value} seasons`}
								main={<PlayerLink p={p} />}
								value={p.ws.toFixed(1)}
								unit="career WS"
							/>
						))}
						{review.hallOfFame.length > 0 ? (
							<>
								<div className="sr-section">Into the Hall of Fame</div>
								<div className="sr-line sr-center-line">
									{review.hallOfFame.map((p, i) => (
										<span key={p.pid}>
											{i > 0 ? ", " : ""}
											<PlayerLink p={p} />
										</span>
									))}
								</div>
							</>
						) : null}
					</div>
				</div>
			),
		});
	}

	slides.push({
		key: "end",
		colors: bg,
		body: (
			<div className="sr-center">
				<div className="sr-kicker">That was</div>
				<div className="sr-huge">{season}</div>
				<button type="button" className="sr-end-btn" onClick={onClose}>
					Done
				</button>
			</div>
		),
	});

	return slides;
};

export const SeasonReview = ({
	season,
	onClose,
}: {
	season: number;
	onClose: () => void;
}) => {
	const [review, setReview] = useState<Review | undefined | null>(null);

	useEffect(() => {
		let cancelled = false;
		(async () => {
			const value = await toWorker("main", "getSeasonReview", season);
			if (!cancelled) {
				setReview(value);
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [season]);

	return (
		<StoryPlayer
			slides={review ? buildSlides(review, onClose) : []}
			loading={review === null}
			empty="Nothing to review yet."
			onClose={onClose}
		/>
	);
};

export const SeasonReviewButton = ({ season }: { season: number }) => {
	const [open, setOpen] = useState(false);
	if (__SPORT !== "basketball") {
		return null;
	}
	return (
		<>
			<button
				type="button"
				className="btn btn-primary mt-3 mb-3"
				onClick={() => setOpen(true)}
			>
				Season in review
			</button>
			{open ? (
				<SeasonReview season={season} onClose={() => setOpen(false)} />
			) : null}
		</>
	);
};
