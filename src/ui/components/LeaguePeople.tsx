import { useEffect, useState } from "react";
import {
	gmOf,
	isAtLeast,
	isGm,
	LEVEL_NAMES,
	LEVELS,
	mayChangeLevel,
	mayChangeTeam,
	readDeviceId,
	type Level,
	type OnlinePassword,
	type OnlinePeople,
	type OnlinePerson,
	type Part,
	type PeopleAsk,
	type TeamPart,
} from "../../common/leaguePeople.ts";
import {
	isInTheGame,
	SEEN_EVERY_MS,
	type MpRoom,
} from "../../common/onlineLeague.ts";
import { orderBy } from "../../common/utils.ts";
import { confirm } from "../util/confirm.tsx";
import { useLocal } from "../util/local.ts";
import { relativeTime } from "../util/relativeTime.ts";
import { safeLocalStorage } from "../util/safeLocalStorage.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";
import { ActionButton } from "./ActionButton.tsx";
import { CopyableText } from "./CopyableText.tsx";
import { Modal } from "./Modal.tsx";
import {
	AwayHelp,
	OtherDevicesHelp,
	PasswordHelp,
	RolesHelp,
	TeamsHelp,
	TheirIdHelp,
	YourIdHelp,
} from "./MultiplayerHelp.tsx";
import { ResponsiveTableWrapper } from "./ResponsiveTableWrapper.tsx";
import { TeamLogoInline } from "./TeamLogoInline.tsx";

// WHO IS WHO in a league with a server of its own (common/leaguePeople.ts), for
// everybody in it to see, and for whoever may to change. The server has the
// last word (server/people.ts): nothing is shown as done until it is.

const ask = (name: PeopleAsk, param?: unknown) =>
	toWorker("main", "askOfPeople", { name, param });

const useAsk = () => {
	const [asking, setAsking] = useState(false);
	// (Undefined: it wasn't done, and why has been said.)
	const run = async <T,>(action: () => Promise<T>) => {
		setAsking(true);
		try {
			return { done: await action() };
		} catch (error) {
			showNotification({ type: "error", text: error.message });
		} finally {
			setAsking(false);
		}
	};
	return { asking, run };
};

// A password is known only where it was made, till it's used.
const passwordsKey = (lid: number) => `onlinePasswords-${lid}`;
const passwordsHere = (lid: number): Record<string, string> => {
	try {
		return JSON.parse(safeLocalStorage.getItem(passwordsKey(lid)) ?? "{}");
	} catch {
		return {};
	}
};
const makePassword = async (
	lid: number,
	param: Part | { device: true },
	there: OnlinePassword[],
) => {
	const { id, password } = (await ask("makePassword", param)) as {
		id: string;
		password: string;
	};
	const known = passwordsHere(lid);
	safeLocalStorage.setItem(
		passwordsKey(lid),
		JSON.stringify({
			...Object.fromEntries(
				there.flatMap(({ id }) => (known[id] ? [[id, known[id]]] : [])),
			),
			[id]: password,
		}),
	);
	return password;
};

type Teams = { tid: number; region: string; name: string }[];
const useTeams = () => {
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	return orderBy(
		teamInfoCache
			.map((t, tid) => ({ ...t, tid }))
			.filter((t) => t && !t.disabled),
		["region", "name"],
	);
};

const jobName = (team: TeamPart, teams: Teams) => {
	const t = teams.find(({ tid }) => tid === team.tid);
	return `${team.assistant ? "Assistant GM" : "GM"}, ${t?.region} ${t?.name}`;
};
const partName = ({ level, team }: Part, teams: Teams) =>
	[level && LEVEL_NAMES[level], team && jobName(team, teams)]
		.filter(Boolean)
		.join(", ");

const canEdit = (me: OnlinePerson | undefined, who: OnlinePerson) =>
	(who.team !== undefined && mayChangeTeam(me, who, undefined)) ||
	(who.level !== undefined && mayChangeLevel(me, who, undefined)) ||
	(isAtLeast(me?.level, "mod") && me!.id === who.id) ||
	(isAtLeast(me?.level, "mod") && mayChangeTeam(me, who, who.team));

// Somebody's team and role: that of a person who's there, or for a newcomer.
type Editing = { person?: OnlinePerson; part: Part };

const EditPerson = ({
	lid,
	me,
	online: { people, passwords },
	start: { person, part },
	teams,
	onClose,
}: {
	lid: number;
	me: OnlinePerson;
	online: OnlinePeople;
	start: Editing;
	teams: Teams;
	onClose: () => void;
}) => {
	const [team, setTeam] = useState(part.team);
	const [level, setLevel] = useState(part.level);
	const [id, setId] = useState("");
	const [password, setPassword] = useState<string>();
	const { asking, run } = useAsk();

	const there = team && !team.assistant ? gmOf(people, team.tid) : undefined;
	const mayHave = (to: TeamPart | undefined) =>
		mayChangeTeam(
			me,
			person,
			to,
			to && !to.assistant ? gmOf(people, to.tid) : undefined,
		);
	const tids = teams
		.map(({ tid }) => tid)
		.filter(
			(tid) =>
				tid === person?.team?.tid ||
				mayHave({ tid }) ||
				mayHave({ tid, assistant: true }),
		);
	const levels = LEVELS.toReversed().filter(
		(level) => level === person?.level || mayChangeLevel(me, person, level),
	);
	const mayHaveNone =
		person?.level === undefined || mayChangeLevel(me, person, undefined);

	const isTeamNew =
		team?.tid !== person?.team?.tid ||
		team?.assistant !== person?.team?.assistant;
	const changes = {
		...(isTeamNew ? { team: team ?? null } : {}),
		...(level === person?.level ? {} : { level: level ?? null }),
	};
	const isNew = Object.keys(changes).length > 0;

	const sure = async () => {
		if (isTeamNew && there && there.id !== person?.id) {
			const t = teams.find(({ tid }) => tid === team!.tid)!;
			const proceed = await confirm(
				`Replace ${there.name} as GM of the ${t.region} ${t.name}?`,
				{ okText: "Replace GM" },
			);
			if (!proceed) {
				return false;
			}
		}
		if (level === "commissioner" && person?.level !== "commissioner") {
			return Boolean(
				await confirm(
					`Make ${person?.name ?? "them"} the commissioner? You'll be a co-commissioner, and only they can change that.`,
					{ okText: "Make commissioner" },
				),
			);
		}
		return true;
	};
	const give = async (to: { person: string } | { id: string }, param = {}) => {
		if (await sure()) {
			const given = await run(() => ask("give", { to, ...changes, ...param }));
			if (given) {
				onClose();
			}
		}
	};

	return (
		<Modal show onHide={onClose}>
			<Modal.Header closeButton>
				<Modal.Title>{person?.name ?? "Add person"}</Modal.Title>
			</Modal.Header>
			<Modal.Body>
				{password ? (
					<CopyableText
						label="Password"
						value={password}
						description={`${partName({ level, team }, teams)}. Works once, for 7 days. Send it only to them.`}
					/>
				) : (
					<form
						id="online-person"
						onSubmit={(event) => {
							event.preventDefault();
							void give(person ? { person: person.id } : { id });
						}}
					>
						<div className="mb-3">
							<label className="form-label" htmlFor="online-person-team">
								Team
							</label>
							<div className="input-group">
								<select
									id="online-person-team"
									className="form-select"
									value={team?.tid ?? ""}
									disabled={asking}
									onChange={(event) => {
										const tid = Number.parseInt(event.target.value);
										setTeam(
											Number.isNaN(tid)
												? undefined
												: mayHave({ tid }) && !gmOf(people, tid)
													? { tid }
													: { tid, assistant: true },
										);
									}}
								>
									<option value="">None</option>
									{teams
										.filter(({ tid }) => tids.includes(tid))
										.map(({ tid, region, name }) => {
											const gm = gmOf(people, tid)?.name;
											return (
												<option key={tid} value={tid}>
													{region} {name}
													{gm ? ` (${gm})` : null}
												</option>
											);
										})}
								</select>
								{team ? (
									<select
										aria-label="GM or assistant GM"
										className="form-select"
										style={{ flex: "0 0 auto", width: "auto" }}
										value={team.assistant ? "assistant" : "gm"}
										disabled={asking}
										onChange={(event) => {
											setTeam({
												tid: team.tid,
												...(event.target.value === "assistant"
													? { assistant: true }
													: {}),
											});
										}}
									>
										<option
											value="gm"
											disabled={!mayHave({ tid: team.tid }) && isTeamNew}
										>
											GM
										</option>
										<option value="assistant">Assistant GM</option>
									</select>
								) : null}
							</div>
						</div>
						{levels.length > (person?.level && !mayHaveNone ? 1 : 0) ? (
							<div className="mb-3">
								<label className="form-label" htmlFor="online-person-level">
									Role
								</label>
								<RolesHelp />
								<select
									id="online-person-level"
									className="form-select"
									value={level ?? ""}
									disabled={asking}
									onChange={(event) => {
										setLevel((event.target.value || undefined) as Level);
									}}
								>
									{mayHaveNone ? <option value="">None</option> : null}
									{levels
										// (That one goes to somebody who is there to see.)
										.filter((level) => person || level !== "commissioner")
										.map((level) => (
											<option key={level} value={level}>
												{LEVEL_NAMES[level]}
											</option>
										))}
								</select>
							</div>
						) : null}
						{person ? null : (
							<div>
								<label className="form-label" htmlFor="online-person-id">
									Their ID
								</label>
								<TheirIdHelp />
								<input
									id="online-person-id"
									className="form-control"
									type="text"
									autoCapitalize="characters"
									autoComplete="off"
									spellCheck={false}
									value={id}
									disabled={asking}
									onChange={(event) => {
										setId(event.target.value);
									}}
								/>
								<div className="form-text">
									They see it once they've joined. Or send them a password
									instead.
								</div>
							</div>
						)}
					</form>
				)}
			</Modal.Body>
			<Modal.Footer>
				{password ? (
					<button type="button" className="btn btn-primary" onClick={onClose}>
						Done
					</button>
				) : person ? (
					<>
						{mayHaveNone && mayHave(undefined) ? (
							<button
								type="button"
								className="btn btn-danger me-auto"
								disabled={asking}
								onClick={() => {
									void (async () => {
										const isMe = person.id === me.id;
										const proceed = await confirm(
											isMe
												? "Become a viewer? You can't do anything in the league then."
												: `Remove ${person.name}? They can still watch the league as a viewer.`,
											{ okText: isMe ? "Become a viewer" : "Remove" },
										);
										if (
											proceed &&
											(await run(() =>
												ask("give", {
													to: { person: person.id },
													...(person.team ? { team: null } : {}),
													...(person.level ? { level: null } : {}),
												}),
											))
										) {
											onClose();
										}
									})();
								}}
							>
								{person.id === me.id ? "Become a viewer" : "Remove"}
							</button>
						) : null}
						<ActionButton
							type="submit"
							form="online-person"
							disabled={!isNew}
							processing={asking}
							processingText="Saving"
						>
							Save
						</ActionButton>
					</>
				) : (
					<>
						<button
							type="button"
							className="btn btn-secondary"
							disabled={asking || !isNew}
							onClick={() => {
								void (async () => {
									const made =
										(await sure()) &&
										(await run(() =>
											makePassword(lid, { level, team }, passwords),
										));
									if (made) {
										setPassword(made.done);
									}
								})();
							}}
						>
							Create password
						</button>
						<ActionButton
							type="submit"
							form="online-person"
							disabled={!isNew || readDeviceId(id) === undefined}
							processing={asking}
							processingText="Adding"
						>
							Add
						</ActionButton>
					</>
				)}
			</Modal.Footer>
		</Modal>
	);
};

// What a viewer has to become more than that.
const Viewer = ({ deviceId }: { deviceId: string }) => {
	const [password, setPassword] = useState("");
	const [wrong, setWrong] = useState<string>();
	const [asking, setAsking] = useState(false);

	return (
		<>
			<CopyableText
				className="mb-3"
				help={<YourIdHelp />}
				label="Your ID"
				value={deviceId}
				description="You're a viewer. To get a team, send this to the commissioner or a mod."
			/>
			<form
				className="mb-3"
				onSubmit={(event) => {
					event.preventDefault();
					void (async () => {
						setAsking(true);
						try {
							const { effective: name } = await toWorker(
								"main",
								"getSyncDeviceName",
								undefined,
							);
							await ask("password", { password, name });
							setPassword("");
						} catch (error) {
							setWrong(error.message);
						}
						setAsking(false);
					})();
				}}
			>
				<label className="form-label" htmlFor="online-password">
					Password
				</label>
				<PasswordHelp />
				<div className="input-group">
					<input
						id="online-password"
						className="form-control"
						type="text"
						autoCapitalize="characters"
						autoComplete="off"
						spellCheck={false}
						value={password}
						disabled={asking}
						onChange={(event) => {
							setPassword(event.target.value);
							setWrong(undefined);
						}}
					/>
					<ActionButton
						type="submit"
						variant="secondary"
						disabled={password.trim() === ""}
						processing={asking}
						processingText="Checking"
					>
						Enter
					</ActionButton>
				</div>
				{wrong === undefined ? null : (
					<div className="text-danger mt-1">{wrong}</div>
				)}
			</form>
		</>
	);
};

const Passwords = ({
	lid,
	me,
	passwords,
	teams,
}: {
	lid: number;
	me: OnlinePerson;
	passwords: OnlinePassword[];
	teams: Teams;
}) => {
	const { asking, run } = useAsk();
	const here = passwordsHere(lid);

	return (
		<ResponsiveTableWrapper nonfluid>
			<table className="table table-striped table-borderless table-sm align-middle">
				<thead>
					<tr>
						<th>Unused password</th>
						<th>For</th>
						<th>By</th>
						<th>Until</th>
						<th />
					</tr>
				</thead>
				<tbody>
					{passwords.map((password) => (
						<tr key={password.id}>
							<td>{here[password.id]}</td>
							<td className="text-wrap">{partName(password, teams)}</td>
							<td>{password.by}</td>
							<td>
								{new Date(password.till).toLocaleDateString("en-US", {
									month: "short",
									day: "numeric",
								})}
							</td>
							<td>
								{password.by === me.name ||
								isAtLeast(me.level, "coCommissioner") ? (
									<button
										type="button"
										className="btn btn-light-bordered btn-xs"
										disabled={asking}
										onClick={() => {
											void run(() => ask("dropPassword", { id: password.id }));
										}}
									>
										Cancel
									</button>
								) : null}
							</td>
						</tr>
					))}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	);
};

// Another phone or computer of the same person's.
const OtherDevices = ({
	lid,
	me,
	passwords,
}: {
	lid: number;
	me: OnlinePerson;
	passwords: OnlinePassword[];
}) => {
	const { asking, run } = useAsk();
	const mine = passwords.find(({ person }) => person === me.id);
	const password = mine && passwordsHere(lid)[mine.id];

	return (
		<div className="mb-3">
			{password ? (
				<CopyableText
					help={<OtherDevicesHelp />}
					label="Your other devices"
					value={password}
					description="Open the league link there and enter this password. It works once, for an hour."
				/>
			) : (
				<div className="form-label">
					Your other devices
					<OtherDevicesHelp />
				</div>
			)}
			<div className={password ? "mt-2" : undefined}>
				{password ? null : (
					<button
						type="button"
						className="btn btn-secondary me-2"
						disabled={asking}
						onClick={() => {
							void run(() => makePassword(lid, { device: true }, passwords));
						}}
					>
						Create password
					</button>
				)}
				{me.uids.length > 1 ? (
					<button
						type="button"
						className="btn btn-light-bordered"
						disabled={asking}
						onClick={() => {
							void (async () => {
								if (
									await confirm(
										"Sign out all of your other devices? They can still watch the league as viewers.",
										{ okText: "Sign out" },
									)
								) {
									await run(() => ask("signOut"));
								}
							})();
						}}
					>
						Sign out other devices
					</button>
				) : null}
			</div>
		</div>
	);
};

const Away = ({ me }: { me: OnlinePerson }) => {
	const { asking, run } = useAsk();
	return (
		<div className="form-check form-switch mb-3">
			<input
				className="form-check-input"
				type="checkbox"
				role="switch"
				id="online-away"
				checked={me.away === true}
				disabled={asking}
				onChange={(event) => {
					void run(() => ask("away", event.target.checked));
				}}
			/>
			<label className="form-check-label" htmlFor="online-away">
				Away
			</label>
			<AwayHelp />
		</div>
	);
};

export const LeaguePeople = ({
	lid,
	mpRoom: { at, deviceId, people: online, peopleSeen, viewers },
}: {
	lid: number;
	mpRoom: MpRoom;
}) => {
	const { mpPart } = useLocal(["mpPart"]);
	const teams = useTeams();
	const [editing, setEditing] = useState<Editing>();

	useEffect(() => {
		const look = () => {
			void toWorker("main", "whoIsHere", undefined);
		};
		look();
		const timer = setInterval(look, SEEN_EVERY_MS / 2);
		return () => {
			clearInterval(timer);
		};
	}, []);

	if (!online) {
		return null;
	}
	const { people, passwords } = online;
	const me = people.find(({ id }) => id === mpPart?.id);
	const isMod = isAtLeast(me?.level, "mod");
	const leaders = LEVELS.toReversed().flatMap((level) =>
		orderBy(
			people.filter((person) => person.level === level),
			"name",
		),
	);

	const when = (person: OnlinePerson | undefined) => {
		const seen = person && peopleSeen[person.id];
		if (person?.away && isGm(person)) {
			return "Away";
		}
		return person && (person === me || isInTheGame(seen, at))
			? "Now"
			: seen === undefined
				? null
				: relativeTime(new Date(seen));
	};
	const nameOf = (person: OnlinePerson) =>
		canEdit(me, person) ? (
			<button
				type="button"
				className="btn btn-link p-0 border-0 align-baseline text-start"
				onClick={() => {
					setEditing({ person, part: person });
				}}
			>
				{person.name}
			</button>
		) : (
			person.name
		);

	return (
		<>
			{!me && deviceId ? <Viewer deviceId={deviceId} /> : null}

			<div className="form-label">
				Roles
				<RolesHelp />
			</div>
			<ResponsiveTableWrapper nonfluid>
				<table className="table table-striped table-borderless table-sm align-middle">
					<thead>
						<tr>
							<th>Name</th>
							<th>Role</th>
							<th>Online</th>
						</tr>
					</thead>
					<tbody>
						{leaders.map((person) => (
							<tr
								key={person.id}
								className={person === me ? "table-info" : undefined}
							>
								<td>{nameOf(person)}</td>
								<td>{LEVEL_NAMES[person.level!]}</td>
								<td>{when(person)}</td>
							</tr>
						))}
					</tbody>
				</table>
			</ResponsiveTableWrapper>
			{isAtLeast(me?.level, "coCommissioner") ? (
				<button
					type="button"
					className="btn btn-light-bordered mb-3"
					onClick={() => {
						setEditing({ part: { level: "mod" } });
					}}
				>
					Add person
				</button>
			) : null}

			<div className="form-label">
				Teams
				<TeamsHelp />
			</div>
			<ResponsiveTableWrapper nonfluid>
				<table className="table table-striped table-borderless table-sm align-middle">
					<thead>
						<tr>
							<th>Team</th>
							<th>GM</th>
							<th>Assistant GM</th>
							<th>Online</th>
							{isMod ? <th /> : null}
						</tr>
					</thead>
					<tbody>
						{teams.map((t) => {
							const gm = gmOf(people, t.tid);
							const assistants = people.filter(
								(person) => person.team?.tid === t.tid && !isGm(person),
							);
							return (
								<tr
									key={t.tid}
									className={me?.team?.tid === t.tid ? "table-info" : undefined}
								>
									<td>
										<div className="d-flex align-items-center gap-1">
											<TeamLogoInline
												imgURL={t.imgURL}
												imgURLSmall={t.imgURLSmall}
												includePlaceholderIfNoLogo
											/>
											<div>
												<span className="d-none d-sm-inline">{t.region} </span>
												{t.name}
											</div>
										</div>
									</td>
									<td>{gm ? nameOf(gm) : null}</td>
									<td>
										{assistants.map((person) => (
											<div key={person.id}>{nameOf(person)}</div>
										))}
									</td>
									<td>{when(gm)}</td>
									{isMod ? (
										<td>
											<button
												type="button"
												className="btn btn-light-bordered btn-xs"
												onClick={() => {
													setEditing({
														part: {
															team: gm
																? { tid: t.tid, assistant: true }
																: { tid: t.tid },
														},
													});
												}}
											>
												Add
											</button>
										</td>
									) : null}
								</tr>
							);
						})}
					</tbody>
				</table>
			</ResponsiveTableWrapper>

			{viewers && viewers.count > 0 ? (
				<div className="mb-3">
					<div className="form-label">Viewers today</div>
					{viewers.names.join(", ")}
					{viewers.count > viewers.names.length
						? ` and ${viewers.count - viewers.names.length} more`
						: null}
				</div>
			) : null}

			{isMod && passwords.some(({ person }) => person === undefined) ? (
				<Passwords
					lid={lid}
					me={me!}
					passwords={passwords.filter(({ person }) => person === undefined)}
					teams={teams}
				/>
			) : null}

			{me && isGm(me) ? <Away me={me} /> : null}

			{me ? <OtherDevices lid={lid} me={me} passwords={passwords} /> : null}

			{editing && me ? (
				<EditPerson
					lid={lid}
					me={me}
					online={online}
					start={editing}
					teams={teams}
					onClose={() => {
						setEditing(undefined);
					}}
				/>
			) : null}
		</>
	);
};
