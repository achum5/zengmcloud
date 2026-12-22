import { lazy, Suspense, useEffect, useState } from "react";
import { toWorker } from "../util/toWorker.ts";
import { StoryIcon } from "./LeagueHub/GameCard.tsx";

const NightlyRecap = lazy(() => import("./NightlyRecap/index.tsx"));

type Night = { season: number; day: number; college: boolean };

// A finished game's story, by its replay's button: its night's, opened on
// this game - as the Daily Schedule's Story buttons do. Shown whenever the
// game still has one, replay saved or not.
export const GameStoryButton = ({
	gid,
	className,
}: {
	gid: number;
	// Just the stories' mark, of this class (see WatchReplayButton).
	className?: string;
}) => {
	const [night, setNight] = useState<(Night & { gid: number }) | undefined>();
	const [open, setOpen] = useState<{ gid: number } | undefined>();

	useEffect(() => {
		let mounted = true;
		setOpen(undefined);
		(async () => {
			try {
				const got = await toWorker("main", "gameStoryNight", gid);
				if (mounted) {
					setNight(got ? { ...got, gid } : undefined);
				}
			} catch (error) {
				console.error(error);
			}
		})();
		return () => {
			mounted = false;
		};
	}, [gid]);

	if (night?.gid !== gid) {
		return null;
	}

	return (
		<>
			<button
				type="button"
				className={className ?? "btn btn-secondary btn-sm text-nowrap"}
				onClick={() => setOpen({ gid })}
				title="Story"
				aria-label="Story"
			>
				{className ? <StoryIcon /> : "Story"}
			</button>
			{open ? (
				<Suspense fallback={null}>
					<NightlyRecap
						season={night.season}
						day={night.day}
						college={night.college}
						open={open}
						cover={false}
						onBusy={(busy) => {
							if (!busy) {
								setOpen(undefined);
							}
						}}
						onNone={() => setOpen(undefined)}
					/>
				</Suspense>
			) : null}
		</>
	);
};
