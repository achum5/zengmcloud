import { useEffect, useState } from "react";
import {
	enablePushNotifications,
	getPushPermission,
	pushConfigured,
	pushSupported,
	restorePushNotifications,
} from "../util/pushNotifications.ts";
import {
	canPush,
	turnOffLeaguePush,
	turnOnLeaguePush,
	useIsLeaguePushOn,
} from "../util/leaguePush.ts";
import { ActionButton } from "./ActionButton.tsx";

type PushPermission = "default" | "denied" | "granted";

const HomeScreenFirst = () => (
	<div className="text-body-secondary">
		On iPhone, tap Share &gt; Add to Home Screen, then turn them on from the app
		on your home screen.
	</div>
);

const Problem = ({
	error,
	isBlocked,
}: {
	error: string | undefined;
	isBlocked: boolean;
}) =>
	error !== undefined || isBlocked ? (
		<div className="text-danger mt-1">
			{error ??
				"Notifications are blocked for this site in your browser's settings."}
		</div>
	) : null;

// In a league with a server of its own, which sends them (util/leaguePush.ts).
export const LeaguePush = () => {
	const isOn = useIsLeaguePushOn();
	const [busy, setBusy] = useState(false);
	const [error, setError] = useState<string>();

	return (
		<div className="mb-3">
			<div className="form-label">Phone notifications</div>
			{canPush() ? (
				<>
					{isOn ? (
						<span className="text-success me-2">On for this device</span>
					) : null}
					<ActionButton
						variant="secondary"
						processing={busy}
						onClick={async () => {
							setError(undefined);
							setBusy(true);
							try {
								await (isOn ? turnOffLeaguePush() : turnOnLeaguePush());
							} catch (error) {
								setError(error.message);
							}
							setBusy(false);
						}}
					>
						{isOn ? "Turn off" : "Turn on"}
					</ActionButton>
				</>
			) : (
				<HomeScreenFirst />
			)}
			<Problem error={error} isBlocked={getPushPermission() === "denied"} />
		</div>
	);
};

// Pushes to this phone while the game is closed. Only the game's own online
// project can send them: that takes a server.
export const PhoneNotifications = () => {
	const [pushSupport, setPushSupport] = useState(true);
	const [pushPermission, setPushPermission] =
		useState<PushPermission>(getPushPermission());
	const [pushBusy, setPushBusy] = useState(false);
	const [pushError, setPushError] = useState<string | undefined>();
	const [pushRedone, setPushRedone] = useState(false);

	// Detect push support once, and silently re-assert the token after a refresh
	// if the user had already enabled it.
	useEffect(() => {
		let cancelled = false;
		(async () => {
			const supported = await pushSupported();
			if (cancelled) {
				return;
			}
			setPushSupport(supported);
			if (supported) {
				await restorePushNotifications();
				if (!cancelled) {
					setPushPermission(getPushPermission());
				}
			}
		})();
		return () => {
			cancelled = true;
		};
	}, []);

	const enablePush = async () => {
		setPushError(undefined);
		setPushRedone(false);
		setPushBusy(true);
		try {
			const was = getPushPermission();
			await enablePushNotifications();
			setPushPermission(getPushPermission());
			setPushRedone(was === "granted");
		} catch (error_) {
			setPushError((error_ as Error).message ?? String(error_));
		} finally {
			setPushBusy(false);
		}
	};

	return (
		<div className="mb-3">
			<div className="form-label">Phone notifications</div>
			{!pushSupport ? (
				<HomeScreenFirst />
			) : (
				<>
					{pushPermission === "granted" ? (
						<span className="text-success me-2">On for this device</span>
					) : null}
					<ActionButton
						variant="secondary"
						disabled={!pushConfigured()}
						processing={pushBusy}
						onClick={enablePush}
					>
						{pushPermission !== "granted"
							? "Turn on"
							: pushRedone
								? "Turned on again"
								: "Turn on again"}
					</ActionButton>
				</>
			)}
			<Problem error={pushError} isBlocked={pushPermission === "denied"} />
		</div>
	);
};
