import clsx from "clsx";
import { useEffect, useEffectEvent, useState } from "react";
import { GAME_NAME } from "../../common/constants.ts";
import {
	newKey,
	readInvite,
	type LeagueInvite,
} from "../../common/leagueInvite.ts";
import type { LeagueAtDoor } from "../../common/onlineLeague.ts";
import { choice } from "../../common/random.ts";
import { orderBy } from "../../common/utils.ts";
import { ActionButton } from "../components/ActionButton.tsx";
import { JoinLinkHelp, JoinTeamHelp } from "../components/MultiplayerHelp.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { getStoredSync, setStoredSync } from "../util/autoReconnectSync.ts";
import { confirm } from "../util/confirm.tsx";
import { useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";

// With nothing to download yet, how often it's looked for.
const LOOK_AGAIN_MS = 5_000;

// The league behind a link when it's on this device already: its link opens it.
const findHere = async (code: string) => {
	const leagues = await toWorker("main", "getLeagues", undefined);
	return leagues.find(({ lid }) => getStoredSync(lid)?.code === code)?.lid;
};

const PasteLink = ({
	onInvite,
}: {
	onInvite: (invite: LeagueInvite) => void;
}) => {
	const [text, setText] = useState("");
	const [wrong, setWrong] = useState(false);

	return (
		<form
			onSubmit={(event) => {
				event.preventDefault();
				const invite = readInvite(text);
				if (invite) {
					onInvite(invite);
				} else {
					setWrong(true);
				}
			}}
		>
			<label className="form-label" htmlFor="join-link">
				League link
			</label>
			<JoinLinkHelp />
			<div className="input-group">
				<input
					id="join-link"
					className={clsx("form-control", { "is-invalid": wrong })}
					type="text"
					autoCapitalize="off"
					autoComplete="off"
					spellCheck={false}
					value={text}
					onChange={(event) => {
						setText(event.target.value);
						setWrong(false);
					}}
				/>
				<button
					className="btn btn-primary"
					type="submit"
					disabled={text.trim() === ""}
				>
					Join
				</button>
			</div>
			{wrong ? (
				<div className="text-danger mt-1">Invalid league link.</div>
			) : null}
			<div className="form-text">
				Ask a friend for this. It's under Tools &gt; Multiplayer in their
				league.
			</div>
		</form>
	);
};

type Door = NonNullable<Awaited<ReturnType<typeof lookIn>>>;
const lookIn = ({ code, config, teamKey }: LeagueInvite, ask: boolean) =>
	toWorker("main", "lookInLeague", { code, config, teamKey, ask });

const JoinForm = ({
	invite,
	about,
	door: { gms, hasServer, yours },
	onTaken,
}: {
	invite: LeagueInvite;
	about: NonNullable<LeagueAtDoor["about"]>;
	door: Door;
	onTaken: () => void;
}) => {
	const { mpDownloading } = useLocal(["mpDownloading"]);
	const [name, setName] = useState("");
	const [tid, setTid] = useState(yours);
	const [joining, setJoining] = useState(false);

	useEffect(() => {
		void (async () => {
			const { stored } = await toWorker("main", "getSyncDeviceName", undefined);
			setName((before) => before || stored);
		})();
	}, []);

	const teams = orderBy(about.teams, ["region", "name"]);
	const gmOf = (tid: number) => gms[tid]?.name || undefined;
	const free = teams.filter((t) => !gmOf(t.tid));
	// (Where each team has its key, that's the only way to one that's taken.)
	const taken = hasServer ? [] : teams.filter((t) => gmOf(t.tid));

	const team = teams.find((t) => t.tid === tid);
	const gm = team && gmOf(team.tid);

	const join = async () => {
		if (!team) {
			return;
		}
		if (gm && yours === undefined) {
			const itsMe = await confirm(`${gm} runs the ${team.name}. Is that you?`, {
				okText: "That's me",
			});
			if (!itsMe) {
				return;
			}
		}
		setJoining(true);
		try {
			const myName = gm ?? name.trim();
			await toWorker("main", "setSyncDeviceName", myName);
			const { code, config, commissionerKey, teamKey = newKey() } = invite;
			const result = await toWorker("main", "joinLeague", {
				code,
				config,
				tid: team.tid,
				name: myName,
				teamKey,
				again: gm !== undefined,
			});
			if ("why" in result) {
				showNotification({ type: "error", text: result.why });
				setTid(undefined);
				setJoining(false);
				onTaken();
				return;
			}
			setStoredSync(result.lid, {
				code,
				isHost: false,
				// Its first connect is the league's own room.
				pendingJoin: true,
				firebaseConfig: config,
				commissionerKey,
				teamKey,
			});
			await realtimeUpdate([], `/l/${result.lid}`);
		} catch (error) {
			showNotification({
				type: "error",
				text: error.message,
				persistent: true,
			});
			setJoining(false);
		}
	};

	return (
		<form
			onSubmit={async (event) => {
				event.preventDefault();
				await join();
			}}
		>
			<div className="mb-3">
				<label className="form-label" htmlFor="join-team">
					{yours === undefined ? "Pick your team" : "Your team"}
				</label>
				{yours === undefined ? <JoinTeamHelp hasServer={hasServer} /> : null}
				<div className="input-group">
					<select
						id="join-team"
						className="form-select"
						required
						disabled={joining || yours !== undefined}
						value={tid ?? ""}
						onChange={(event) => {
							setTid(Number.parseInt(event.target.value));
						}}
					>
						<option value="" disabled />
						{(yours === undefined
							? free
							: teams.filter((t) => t.tid === yours)
						).map((t) => (
							<option key={t.tid} value={t.tid}>
								{t.region} {t.name}
							</option>
						))}
						{yours === undefined && taken.length > 0 ? (
							<optgroup label="Taken">
								{taken.map((t) => (
									<option key={t.tid} value={t.tid}>
										{t.region} {t.name} ({gmOf(t.tid)})
									</option>
								))}
							</optgroup>
						) : null}
					</select>
					{yours === undefined ? (
						<button
							className="btn btn-light-bordered"
							type="button"
							disabled={joining || free.length === 0}
							onClick={() => {
								setTid(choice(free).tid);
							}}
						>
							Random
						</button>
					) : null}
				</div>
			</div>

			{gm ? null : (
				<div className="mb-3">
					<label className="form-label" htmlFor="join-name">
						Your name
					</label>
					<input
						id="join-name"
						className="form-control"
						type="text"
						maxLength={40}
						autoComplete="nickname"
						required
						disabled={joining}
						value={name}
						onChange={(event) => {
							setName(event.target.value);
						}}
					/>
				</div>
			)}

			<div className="text-center">
				<ActionButton
					size="lg"
					type="submit"
					processing={joining}
					processingText="Downloading"
					progress={Math.round(100 * (mpDownloading ?? 0))}
				>
					Join League
				</ActionButton>
			</div>
		</form>
	);
};

// A league's link, opened: which league it is, and its New League form.
const JoinLeague = () => {
	const [invite, setInvite] = useState(() => readInvite(location.hash));
	const [door, setDoor] = useState<Door | "nothing" | undefined>();
	const [problem, setProblem] = useState<string | undefined>();

	// (Another link opened over this one is the same page with another #.)
	useEffect(() => {
		const changed = () => {
			setInvite(readInvite(location.hash));
			setDoor(undefined);
		};
		window.addEventListener("hashchange", changed);
		return () => {
			window.removeEventListener("hashchange", changed);
		};
	}, []);

	const about = typeof door === "object" ? door.about : undefined;
	useTitleBar({
		title: about ? `Join ${about.name}` : "Join League",
		hideNewWindow: true,
	});

	const waiting =
		invite !== undefined &&
		(door === undefined ||
			(typeof door === "object" &&
				(door.download === "none" || door.about === undefined)));

	const look = useEffectEvent(async () => {
		if (!invite) {
			return;
		}
		try {
			const here = await findHere(invite.code);
			if (here !== undefined) {
				const stored = getStoredSync(here)!;
				setStoredSync(here, {
					...stored,
					commissionerKey: invite.commissionerKey ?? stored.commissionerKey,
					teamKey: invite.teamKey ?? stored.teamKey,
				});
				await realtimeUpdate([], `/l/${here}`, undefined, true);
				return;
			}
			setDoor((await lookIn(invite, door === undefined)) ?? "nothing");
			setProblem(undefined);
		} catch (error) {
			setProblem(error.message);
		}
	});

	useEffect(() => {
		if (!waiting) {
			return;
		}
		void look();
		const timer = setInterval(() => {
			void look();
		}, LOOK_AGAIN_MS);
		return () => {
			clearInterval(timer);
		};
	}, [waiting, invite]);

	let content;
	if (!invite) {
		content = <PasteLink onInvite={setInvite} />;
	} else if (door === "nothing") {
		content = <p className="text-danger">League not found.</p>;
	} else if (!door) {
		content = problem ? (
			<p className="text-danger">{problem}</p>
		) : (
			<p>Loading...</p>
		);
	} else if (door.download === "newer") {
		content = (
			<>
				<p>This league is from a newer version of {GAME_NAME}.</p>
				<button
					type="button"
					className="btn btn-primary"
					onClick={() => {
						location.reload();
					}}
				>
					Update
				</button>
			</>
		);
	} else if (waiting || !about) {
		content = (
			<p>
				Waiting for somebody in this league to open it. Keep this page open.
			</p>
		);
	} else {
		content = (
			<JoinForm
				invite={invite}
				about={about}
				door={door}
				onTaken={() => {
					setDoor(undefined);
				}}
			/>
		);
	}

	return <div style={{ maxWidth: 400 }}>{content}</div>;
};

export default JoinLeague;
