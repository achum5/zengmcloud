import { useEffect, useRef, useState } from "react";
import { confirm } from "../../util/confirm.tsx";
import { useLocal } from "../../util/local.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";

type State =
	| { first: number; to: number; from?: number; next?: number }
	| undefined;

// COLLEGE HISTORY (worker collegeLevel/history.ts, Alex 2026-12-11): in a
// league whose schools arrived after it started, the college seasons before
// they did, played one at a time from the season picked (the league's first
// by default) - every season's games, tournaments, awards and recruiting,
// the pros drafted then playing their college careers on the way. Pressed
// again after it stops, it carries on where it got to.
const CollegeHistory = ({ disabled }: { disabled: boolean }) => {
	const { collegeLevel } = useLocal(["collegeLevel"]);
	const [state, setState] = useState<State>();
	const [from, setFrom] = useState<number | undefined>();
	const [playing, setPlaying] = useState<number | undefined>();
	const stop = useRef(false);

	useEffect(() => {
		let alive = true;
		void (async () => {
			const now = await toWorker("main", "collegeHistoryState", undefined);
			if (alive) {
				setState(now);
			}
		})();
		return () => {
			alive = false;
		};
	}, [collegeLevel]);

	if (
		__SPORT !== "basketball" ||
		!state ||
		(state.next !== undefined && state.next > state.to)
	) {
		return null;
	}

	const started = state.next !== undefined;
	const first = from ?? state.first;
	const years = [];
	for (let year = state.first; year <= state.to; year++) {
		years.push(year);
	}

	const play = async () => {
		if (!started) {
			const proceed = await confirm(
				`Play every college season from ${first} to ${state.to}?`,
				{ okText: "Play" },
			);
			if (!proceed) {
				return;
			}
		}
		stop.current = false;
		setPlaying(state.next ?? first);
		try {
			while (!stop.current) {
				const res = await toWorker("main", "playCollegeHistorySeason", {
					from: first,
				});
				// (A shared league's guard can refuse it - not the device in
				// charge of simming - and say so itself.)
				if (!res) {
					break;
				}
				setState({ ...state, from: res.from, next: res.next });
				if (res.next > res.to) {
					showNotification({
						type: "success",
						text: `College history played, ${res.from}-${res.to}.`,
					});
					break;
				}
				setPlaying(res.next);
			}
		} catch (error) {
			showNotification({
				type: "error",
				text: (error as Error).message,
			});
		} finally {
			setPlaying(undefined);
		}
	};

	if (playing !== undefined) {
		return (
			<div className="d-inline-flex align-items-center gap-2 me-2 mb-3">
				<button className="btn btn-secondary" disabled type="button">
					College {playing}...
				</button>
				<button
					className="btn btn-outline-secondary"
					onClick={() => {
						stop.current = true;
					}}
					title="Stops after this season"
					type="button"
				>
					Stop
				</button>
			</div>
		);
	}

	return (
		<div className="d-inline-flex align-items-center gap-2 me-2 mb-3">
			{!started ? (
				<select
					aria-label="First season"
					className="form-select"
					disabled={disabled}
					onChange={(event) => {
						setFrom(Number.parseInt(event.target.value));
					}}
					style={{ width: "auto" }}
					title="First season"
					value={first}
				>
					{years.map((year) => (
						<option key={year} value={year}>
							{year}
						</option>
					))}
				</select>
			) : null}
			<button
				className="btn btn-secondary"
				disabled={disabled}
				onClick={play}
				title={
					started
						? `${state.next}-${state.to} left`
						: "Every college season before the schools arrived"
				}
				type="button"
			>
				{started ? "Continue College History" : "College History"}
			</button>
		</div>
	);
};

export default CollegeHistory;
