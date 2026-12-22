import { formatGameDate } from "../../common/calendarDates.ts";
import type { ScheduleRow } from "../../common/autoPlayPreview.ts";
import { roomNow } from "../../common/roomClock.ts";

// The auto play schedule's sims to come, a row each: the Auto Play Scheduler's
// Schedule, and the first of it on the header timer's card.

const startOfDay = (ts: number) => new Date(ts).setHours(0, 0, 0, 0);

// "2:15 PM", or "Tue 9:00 AM" when it isn't today.
export const formatWhen = (ts: number) => {
	const d = new Date(ts);
	const time = d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
	return d.toDateString() === new Date(roomNow()).toDateString()
		? time
		: `${d.toLocaleDateString([], { weekday: "short" })} ${time}`;
};

// The real day a sim falls on: "Today", "Tomorrow", "Wed", or "Wed 12/16"
// beyond the coming week.
const formatSimDay = (ts: number, now: number) => {
	const days = Math.round((startOfDay(ts) - startOfDay(now)) / 86_400_000);
	if (days <= 0) {
		return "Today";
	}
	if (days === 1) {
		return "Tomorrow";
	}
	const weekday = new Date(ts).toLocaleDateString([], { weekday: "short" });
	return days < 7
		? weekday
		: `${weekday} ${new Date(ts).toLocaleDateString([], { month: "numeric", day: "numeric" })}`;
};

// A league day's name: its date, or its number with no calendar.
export const leagueDayName = (day: { day: number; date?: string }) =>
	day.date !== undefined
		? formatGameDate(day.date, "monthDay")
		: `Day ${day.day}`;

export const ScheduleTable = ({
	className,
	now,
	realClock,
	rows,
}: {
	className: string;
	now: number;
	realClock: boolean;
	rows: ScheduleRow[];
}) => (
	<table className={className}>
		<thead>
			<tr>
				<th>{realClock ? "Starts" : "Sim"}</th>
				<th>League day</th>
				<th className="text-end">Games</th>
			</tr>
		</thead>
		<tbody>
			{rows.map((row, i) => {
				if (row.type === "stop") {
					return (
						<tr key={i}>
							<td colSpan={3} className="text-body-secondary">
								Stops before {leagueDayName(row.day)} until everyone readies up
							</td>
						</tr>
					);
				}
				const { sim } = row;
				// (A day on the real clock is on from its start.)
				const at = sim.opensAt ?? sim.at;
				const time = new Date(at).toLocaleTimeString([], {
					hour: "numeric",
					minute: "2-digit",
				});
				return (
					<tr key={i}>
						<td className="text-nowrap">
							{formatSimDay(at, now)} {time}
						</td>
						<td>
							{leagueDayName({ day: sim.fromDay, date: sim.fromDate })}
							{sim.events.length > 0 ? (
								<span className="text-body-secondary">
									{" "}
									{sim.events.join(", ")}
								</span>
							) : null}
						</td>
						<td className="text-end">{sim.numGames}</td>
					</tr>
				);
			})}
		</tbody>
	</table>
);
