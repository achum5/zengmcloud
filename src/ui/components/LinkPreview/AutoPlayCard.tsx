import { useMemo } from "react";
import { projectScheduleRows } from "../../../common/autoPlayPreview.ts";
import {
	clockReaches,
	formatClock,
	nextDayFrom,
} from "../../../common/leagueClock.ts";
import { pastDeadline } from "../../../common/scheduleTime.ts";
import { formatTip } from "../../../common/tipTimes.ts";
import type { LinkPreviewAutoPlayCard } from "../../../common/linkPreview.ts";
import {
	formatTimer,
	waitingForText,
} from "../../util/autoPlayCountdownVisible.ts";
import {
	useAutoPlayTimerStore,
	type AutoPlayTimer,
} from "../../util/autoPlayTimer.ts";
import { useLocal } from "../../util/local.ts";
import {
	formatWhen,
	leagueDayName,
	ScheduleTable,
} from "../AutoPlayScheduleTable.tsx";
import { brandVars } from "../TeamBanner.tsx";
import { ScoreLine } from "./parts.tsx";

// (The page's Schedule, its first few.)
const ROWS = 4;

// AUTO PLAY AT A GLANCE (the header timer's quick look, see LinkPreview): on
// the band how long till the next sim and when that is - on the real clock,
// the league's time, how long till the day ends, and till the next tip - then
// the day's games still to tip, and the first of the page's Schedule. It goes
// by the timer it's opened from, and counts along with it.
const Body = ({
	a,
	timer,
}: {
	a: LinkPreviewAutoPlayCard;
	timer: AutoPlayTimer;
}) => {
	const { clock, goesOn, nextRunAt, now, rules, waiting } = timer;
	const {
		mpSyncActive,
		mpSyncHostName,
		mpSyncIsHost,
		mpSyncServer,
		teamInfoCache,
	} = useLocal([
		"mpSyncActive",
		"mpSyncHostName",
		"mpSyncIsHost",
		"mpSyncServer",
		"teamInfoCache",
	]);

	const { preview } = a;
	const opensAt = clock?.opensAt;
	const minute = Math.floor(now / 60_000);
	const rows = useMemo(
		() =>
			projectScheduleRows({
				rules,
				from: new Date(nextDayFrom(clock, now)),
				// (One over: the day on now, on the real clock, is the band's.)
				max: ROWS + 1,
				upcomingDays: preview.upcomingDays,
				amountDays: preview.amountDays,
				afterDeadline: pastDeadline(preview.phase),
			}),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[preview, rules, opensAt, minute],
	)
		.filter((row) => row.type === "stop" || (row.sim.opensAt ?? now) >= now)
		// (No telling when the days after a night that waits are.)
		.slice(0, waiting ? 0 : ROWS);

	const today = preview.upcomingDays[0];
	const dayOn = clock !== undefined && now >= clock.opensAt;
	const games = clock
		? a.games
				.map((game) => ({
					...game,
					at: game.atTip ? clockReaches(clock, game.tip) : undefined,
				}))
				// (One that has tipped is being simmed.)
				.filter(({ at }) => at === undefined || at > now)
		: [];
	const nextTip = dayOn
		? games.find(({ at }) => at !== undefined)?.at
		: undefined;

	const inCharge = !mpSyncActive
		? undefined
		: mpSyncIsHost && !mpSyncServer
			? "You're in charge of simming"
			: mpSyncHostName
				? `${mpSyncHostName} is in charge of simming`
				: undefined;

	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(undefined)}>
				<div className="lp-band-words">
					<div className="lp-kicker">
						{dayOn
							? [
									today && leagueDayName(today),
									waiting ? undefined : `Ends ${formatWhen(clock.closesAt)}`,
								]
									.filter(Boolean)
									.join(" · ")
							: clock
								? "Next day starts in"
								: goesOn
									? "Goes on in"
									: "Next sim in"}
					</div>
					<div className="lp-title lp-timer">
						{waiting
							? waitingForText(waiting, teamInfoCache)
							: dayOn
								? formatClock(clock, now)
								: formatTimer((clock?.opensAt ?? nextRunAt) - now)}
					</div>
					{waiting ? null : dayOn ? (
						nextTip === undefined ? null : (
							<div className="lp-band-sub lp-timer">
								Next tip in {formatTimer(nextTip - now)}
							</div>
						)
					) : (
						<div className="lp-band-sub">
							{formatWhen(clock?.opensAt ?? nextRunAt)}
						</div>
					)}
				</div>
				{/* (Always the day's own end: a number that was the next tip's
				till the last one read as the day being about to end.) */}
				{dayOn && !waiting ? (
					<div className="lp-big lp-big-stat">
						{formatTimer(clock.closesAt - now)}
						<div className="lp-big-label">Till day ends</div>
					</div>
				) : null}
			</div>
			{games.length > 0 ? (
				<div className="lp-scores lp-tips">
					{games.map(({ at, tip, ...game }) => (
						<ScoreLine
							key={game.gid}
							game={{
								...game,
								label: formatTip(tip),
								when: at === undefined ? undefined : formatTimer(at - now),
							}}
						/>
					))}
				</div>
			) : null}
			{rows.length > 0 ? (
				<div className="lp-auto-play">
					<ScheduleTable
						className="table table-sm table-borderless mb-0 lp-table"
						now={now}
						realClock={clock !== undefined}
						rows={rows}
					/>
				</div>
			) : null}
			{inCharge ? <div className="lp-foot">{inCharge}</div> : null}
		</>
	);
};

export const AutoPlayCard = ({ a }: { a: LinkPreviewAutoPlayCard }) => {
	const timer = useAutoPlayTimerStore((state) => state.timer);
	return timer ? <Body a={a} timer={timer} /> : null;
};
