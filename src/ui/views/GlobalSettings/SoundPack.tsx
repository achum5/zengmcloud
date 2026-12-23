import { useRef, useState } from "react";
import { HelpPopover } from "../../components/HelpPopover.tsx";
import { showNotification } from "../../util/showNotification.ts";
import {
	importPack,
	packAbout,
	removePack,
} from "../LiveGame/court3d/sound/pack.ts";

// THE GAME SOUND'S OWN RECORDINGS ON THIS DEVICE (see sound/pack.ts): in
// from a .zip or the files themselves, out again with Remove.

const NAMES: [string, string][] = [
	[
		"Floor",
		"dribble, floor, squeak, step, land, body, fall, slap, chair, catch, swish, rim, spring, glass, dunk, block, whistle, whistleLong, court (loop), shout, call, yell, bench",
	],
	["Horns", "horn, hornShort, buzzer"],
	[
		"Crowd",
		"bed0 to bed3 (loops), cheer, roar, groan, ooh, boo, applause, fans",
	],
	[
		"Music",
		"musicBreak, musicDead, musicOffense, musicDefense, musicSting, chantMvp, chantAir, chantDefense, organ, organOffense, organDefense (loops), organSting",
	],
];

const SHOWN_UNUSED = 3;

const SoundPack = () => {
	const [about, setAbout] = useState(packAbout);
	const [busy, setBusy] = useState(false);
	const input = useRef<HTMLInputElement>(null);

	return (
		<div className="col-sm-3 col-6 mb-3">
			<div className="form-label" title="On this device">
				Sound Pack{" "}
				<HelpPopover title="Sound Pack">
					<p>
						A .zip of audio files, each named for its sound, takes numbered:
						cheer-0.mp3, cheer-1.mp3. Sounds it doesn't have stay as they are.
					</p>
					{NAMES.map(([group, names]) => (
						<p key={group} className="mb-1">
							<b>{group}:</b> {names}
						</p>
					))}
				</HelpPopover>
			</div>
			<div className="d-flex flex-wrap gap-2">
				<button
					type="button"
					className="btn btn-secondary"
					disabled={busy}
					onClick={() => input.current?.click()}
				>
					{busy ? "Importing..." : "Import"}
				</button>
				{about ? (
					<button
						type="button"
						className="btn btn-secondary"
						disabled={busy}
						onClick={async () => {
							await removePack();
							setAbout(undefined);
						}}
					>
						Remove
					</button>
				) : null}
			</div>
			{about ? (
				<div className="form-text text-break">
					{about.name}, {about.sounds} {about.sounds === 1 ? "sound" : "sounds"}
				</div>
			) : null}
			<input
				ref={input}
				type="file"
				accept=".zip,application/zip,audio/*"
				multiple
				hidden
				aria-label="Sound pack file"
				onChange={async (event) => {
					const files = [...(event.target.files ?? [])];
					event.target.value = "";
					if (files.length === 0) {
						return;
					}
					setBusy(true);
					try {
						const { about: next, unused } = await importPack(files);
						setAbout(next);
						showNotification({
							type: "success",
							text:
								`Sound pack in: ${next.sounds} ${next.sounds === 1 ? "sound" : "sounds"}` +
								(unused.length > 0
									? `. Not used: ${unused.slice(0, SHOWN_UNUSED).join(", ")}${unused.length > SHOWN_UNUSED ? ` and ${unused.length - SHOWN_UNUSED} more` : ""}`
									: ""),
						});
					} catch (error) {
						showNotification({
							type: "error",
							text: error.message,
						});
					} finally {
						setBusy(false);
					}
				}}
			/>
		</div>
	);
};

export default SoundPack;
