import { useEffect, useState } from "react";
import { confirm } from "../../util/confirm.tsx";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

// GLOBAL SETTINGS' TEAM INFO PUT ON THIS LEAGUE, ONCE, when pressed (see
// worker realTeamInfoNow.ts): a league otherwise keeps what it was made with.
// With the college level, its college part (School Info) goes on the schools
// in the same press (collegeLevel/schoolInfo.ts). Only in a league whose
// teams or schools the file lists.

const count = (n: number, one: string, many: string) =>
	`${n} ${n === 1 ? one : many}`;

// "a, b and c"
const listOf = (parts: string[]) =>
	parts.length > 1
		? `${parts.slice(0, -1).join(", ")} and ${parts.at(-1)}`
		: (parts[0] ?? "");

const RealTeamInfoApply = ({
	collegeLevel,
	disabled,
}: {
	collegeLevel: boolean;
	disabled: boolean;
}) => {
	const [listed, setListed] = useState({ teams: 0, schools: 0 });
	const [busy, setBusy] = useState(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const [teams, schools] = await Promise.all([
				toWorker("main", "realTeamInfoListed", undefined),
				collegeLevel
					? toWorker("main", "schoolInfoListed", undefined)
					: Promise.resolve(0),
			]);
			if (alive) {
				setListed({ teams, schools });
			}
		})();
		return () => {
			alive = false;
		};
	}, [collegeLevel]);

	if (listed.teams === 0 && listed.schools === 0) {
		return null;
	}

	const what = [
		...(listed.teams > 0
			? [
					"team names, logos, jerseys, courts and score bugs with Team Info's, for every season and saved replay",
				]
			: []),
		...(listed.schools > 0
			? ["schools and conferences with Team Info's college part"]
			: []),
	].join(", and its ");

	return (
		<div className="d-inline-block me-2 mb-3">
			<button
				className="btn btn-secondary"
				disabled={disabled || busy}
				title={`Names, logos, colors, jerseys, courts and score bugs from Team Info in Global Settings${listed.teams > 0 ? ", for every season and saved replay" : ""}${listed.schools > 0 ? ", schools included" : ""}`}
				onClick={async () => {
					const proceed = await confirm(`Replace this league's ${what}?`, {
						okText: "Apply Team Info",
					});
					if (!proceed) {
						return;
					}
					setBusy(true);
					try {
						const result = await toWorker(
							"main",
							"applyRealTeamInfoNow",
							undefined,
						);
						// (In a shared league the multiplayer guard can refuse it
						// before it runs - not connected, still catching up - and
						// says so itself.)
						if (!result) {
							return;
						}
						const { teams, replays, college } = result;
						const parts = [
							...(listed.teams > 0 || !college
								? [count(teams, "team", "teams")]
								: []),
							...(replays > 0 ? [count(replays, "replay", "replays")] : []),
							...(college
								? [
										count(college.schools, "school", "schools"),
										...(college.conferences > 0
											? [
													count(
														college.conferences,
														"conference",
														"conferences",
													),
												]
											: []),
										...(college.rivalries > 0
											? [count(college.rivalries, "rivalry", "rivalries")]
											: []),
										...(college.networks > 0
											? [count(college.networks, "TV network", "TV networks")]
											: []),
									]
								: []),
						];
						showNotification({
							type: "success",
							text: `Team Info applied to ${listOf(parts)}.`,
						});
					} catch (error) {
						showNotification({
							type: "error",
							text: (error as Error).message,
						});
					} finally {
						setBusy(false);
					}
				}}
				type="button"
			>
				Apply Team Info
			</button>
		</div>
	);
};

export default RealTeamInfoApply;
