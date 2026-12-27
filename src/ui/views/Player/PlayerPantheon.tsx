import clsx from "clsx";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import HideableSection from "../../components/HideableSection.tsx";
import { HelpPopover } from "../../components/HelpPopover.tsx";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { toWorker } from "../../util/toWorker.ts";
import type { getPlayerPantheon } from "../../../worker/util/pantheonPlayer.ts";

// Where a player is in the league's Pantheon (views/Pantheon.tsx) and what
// his points there come from. Nothing for a player who isn't in it.

type Data = NonNullable<Awaited<ReturnType<typeof getPlayerPantheon>>>;

const list = (parts: (string | undefined | false)[]) =>
	parts.filter(Boolean).join(", ");

const TEAMS = ["first team", "second team", "third team"];

const STATS: Record<string, string> = {
	pts: "scoring",
	trb: "rebounding",
	ast: "assists",
	stl: "steals",
	blk: "blocks",
};

const shortYear = (season: number) =>
	String(((season % 100) + 100) % 100).padStart(2, "0");

const years = (seasons: readonly number[]) =>
	seasons.map((season) => `'${shortYear(season)}`).join(" ");

const averages = ({ seasons, pts, trb, ast }: Data["peak"]) =>
	`${years(seasons)}: ${pts.toFixed(1)} pts, ${trb.toFixed(1)} reb, ${ast.toFixed(1)} ast`;

const describe = (
	p: Data,
	key: Data["categories"][number]["key"],
): [label: string, detail: string] => {
	const { names } = p;
	switch (key) {
		case "titles": {
			const best = p.titles.filter((title) => title.place === 1).length;
			const second = p.titles.filter((title) => title.place === 2).length;
			return [
				"Titles",
				list([
					`${p.titles.length} (${years(p.titles.map((title) => title.season))})`,
					best > 0 && `best player on ${best}`,
					second > 0 && `second best on ${second}`,
				]),
			];
		}
		case "mvp": {
			const places = (from: number, to: number) =>
				p.mvp.slice(from - 1, to).reduce((total, count) => total + count, 0);
			const won = places(1, 1);
			const top5 = places(2, 5);
			const top10 = places(6, Infinity);
			return [
				names.mvp,
				list([
					won > 0 && `${won} won`,
					top5 > 0 && `${top5} ${won > 0 ? "more " : ""}in the top 5`,
					top10 > 0 && `${top10} ${won + top5 > 0 ? "more " : ""}in the top 10`,
				]),
			];
		}
		case "finalsMvp":
			return [names.finalsMvp, `${p.finalsMvp} won`];
		case "allLeague":
			return [
				names.allLeague,
				list(
					p.allLeague.map(
						(count, i) =>
							count > 0 &&
							`${count} ${TEAMS[i] ?? `${helpers.ordinal(i + 1)} team`}`,
					),
				),
			];
		case "allStar":
			return ["All-Star", String(p.allStar)];
		case "defense":
			return [
				"Defense",
				list([
					p.dpoy > 0 && `${p.dpoy} ${names.dpoy}`,
					p.allDefensive > 0 && `${p.allDefensive} ${names.allDefensive}`,
				]),
			];
		case "leader":
			return [
				"Led the league",
				list(p.leader.map(([stat, count]) => `${count} ${STATS[stat]}`)),
			];
		case "quality":
			return ["Quality seasons", `${p.quality} of ${p.seasons.length}`];
		case "peak":
			return ["Peak", averages(p.peak)];
		case "playoffPeak":
			return ["Playoff peak", averages(p.playoffPeak)];
		case "club42":
			return ["42 Club", years(p.club42)];
	}
};

// What each thing on the list is worth.
const Worth = ({ p }: { p: Data }) => {
	const { names, worth } = p;
	const rows: [string, number][] = [
		["Best player on a champion", worth.titleBest],
		["Second best on a champion", worth.titleSecond],
		["Others on a champion, up to", worth.titleOther],
		[names.mvp, worth.mvp],
		[`Top 5 for ${names.mvp}`, worth.mvpTop5],
		[`Top 10 for ${names.mvp}`, worth.mvpTop10],
		[names.finalsMvp, worth.finalsMvp],
		...worth.allLeague.map(
			(points, i) =>
				[`${names.allLeague} ${TEAMS[i]}`, points] as [string, number],
		),
		["All-Star", worth.allStar],
		[names.dpoy, worth.dpoy],
		[names.allDefensive, worth.allDefensive],
		["Led the league in a stat", worth.leader],
		["Quality season (45% of the best)", worth.quality],
		["Peak: best 3 years in a row, about", worth.peak],
		["Playoff peak: best 2 runs, about", worth.playoffPeak],
		[
			"42 Club: 42 points + rebounds + assists a game in the playoffs",
			worth.club42,
		],
	];
	return (
		<HelpPopover title="Points" maxWidth={380}>
			<table className="table table-sm mb-0 pantheon-worth">
				<tbody>
					{rows.map(([label, points]) => (
						<tr key={label}>
							<td>{label}</td>
							<td className="text-end">{points}</td>
						</tr>
					))}
				</tbody>
			</table>
		</HelpPopover>
	);
};

const Neighbor = ({
	p,
	season,
	side,
}: {
	p: Data["ahead"];
	season: Data["season"];
	side: "behind" | "ahead";
}) =>
	p ? (
		<a
			href={helpers.leagueUrl(["player", p.pid, "pantheon", season])}
			data-no-scroll-reset
		>
			{side === "behind"
				? `‹ ${p.rank} ${p.lastName}`
				: `${p.rank} ${p.lastName} ›`}
		</a>
	) : null;

// Opened from the Pantheon, his page opens here: at once, before anything is
// drawn, and kept here while what's above it settles (pictures, fonts), till
// the reader moves.
const useOpenHere = (key: string | undefined) => {
	const ref = useRef<HTMLDivElement>(null);

	useLayoutEffect(() => {
		const element = ref.current;
		if (key === undefined || !element) {
			return;
		}
		const open = () => {
			element.scrollIntoView({ block: "start", behavior: "instant" });
		};
		open();

		const observer = new ResizeObserver(open);
		observer.observe(document.body);
		const events = ["wheel", "touchstart", "pointerdown", "keydown"] as const;
		const stop = () => {
			clearTimeout(timeout);
			observer.disconnect();
			for (const event of events) {
				window.removeEventListener(event, stop);
			}
		};
		const timeout = setTimeout(stop, 2000);
		for (const event of events) {
			window.addEventListener(event, stop, { passive: true });
		}
		return stop;
	}, [key]);

	return ref;
};

export const PlayerPantheon = ({
	pid,
	opened,
	first,
}: {
	pid: number;
	// The Pantheon his page was opened from, and his place in it.
	opened: Data["season"] | undefined;
	first: Data | undefined;
}) => {
	const { gameSimInProgress } = useLocal(["gameSimInProgress"]);
	const season = opened ?? "current";
	const key = `${pid}:${season}`;
	const [loaded, setLoaded] = useState<
		{ key: string; value: Data | undefined } | undefined
	>();
	const ref = useOpenHere(opened !== undefined && first ? key : undefined);

	useEffect(() => {
		if (gameSimInProgress) {
			return;
		}
		let cancelled = false;
		(async () => {
			const value = await toWorker("main", "getPlayerPantheon", {
				pid,
				season,
			});
			if (!cancelled) {
				setLoaded({ key, value });
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [pid, season, key, gameSimInProgress]);

	const p = loaded?.key === key ? loaded.value : first;
	if (!p) {
		return null;
	}

	const most = Math.max(1, ...p.seasons.map((row) => row.share));
	const gap = list([
		p.ahead &&
			`${(p.ahead.total - p.total).toFixed(1)} points behind ${p.ahead.name}`,
		p.behind &&
			`${(p.total - p.behind.total).toFixed(1)}${p.ahead ? "" : " points"} ahead of ${p.behind.name}`,
	]);

	return (
		<div className="pantheon-player" ref={ref}>
			<HideableSection
				title={season === "current" ? "Pantheon" : `Pantheon after ${season}`}
				titleKeyOverride="Pantheon"
				description={
					<a href={helpers.leagueUrl(["pantheon", season])}>Full pyramid</a>
				}
			>
				<div className="pantheon-place">
					<div>
						<b>{p.name}</b> {helpers.ordinal(p.rank)} all-time, {p.level}{" "}
						<Worth p={p} />
					</div>
					<div className="pantheon-nav">
						<Neighbor p={p.behind} season={season} side="behind" />
						{p.behind && p.ahead ? <span className="pantheon-bar" /> : null}
						<Neighbor p={p.ahead} season={season} side="ahead" />
					</div>
				</div>
				<table className="table table-sm pantheon-table">
					<thead>
						<tr>
							<th />
							<th className="pantheon-num">Points</th>
							<th className="pantheon-num">All-time</th>
						</tr>
					</thead>
					<tbody>
						{p.categories.map(({ key, points, rank }) => {
							const [label, detail] = describe(p, key);
							return (
								<tr key={key}>
									<td>
										<div className="pantheon-why">
											<b>{label}</b>
											<span>{detail}</span>
										</div>
									</td>
									<td className="pantheon-num">{points.toFixed(1)}</td>
									<td className="pantheon-num">
										{rank === undefined ? null : helpers.ordinal(rank)}
									</td>
								</tr>
							);
						})}
						<tr className="fw-bold">
							<td>Total</td>
							<td className="pantheon-num">{p.total.toFixed(1)}</td>
							<td className="pantheon-num">{helpers.ordinal(p.rank)}</td>
						</tr>
					</tbody>
				</table>
				<div
					className={clsx("pantheon-seasons", {
						"pantheon-seasons-many": p.seasons.length > 12,
					})}
				>
					{p.seasons.map((row) => (
						<div key={row.season} className="pantheon-season">
							<div className="pantheon-season-bar">
								{row.mvp ? (
									<div className="pantheon-label">{p.names.mvp}</div>
								) : null}
								{row.title ? <div className="pantheon-label">Title</div> : null}
								<div
									className={clsx("pantheon-fill", {
										"pantheon-fill-title": row.title,
									})}
									style={{ height: `${(100 * row.share) / most}px` }}
								/>
							</div>
							<div className="pantheon-year" title={String(row.season)}>
								{shortYear(row.season)}
							</div>
						</div>
					))}
				</div>
				{gap === "" ? null : <p className="mt-2 mb-0">{gap}</p>}
			</HideableSection>
		</div>
	);
};
