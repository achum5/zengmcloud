import { useEffect, useState } from "react";
import {
	enablePushNotifications,
	getPushPermission,
	pushConfigured,
	pushSupported,
	restorePushNotifications,
} from "../util/pushNotifications.ts";
import { ActionButton } from "./ActionButton.tsx";

type PushPermission = "default" | "denied" | "granted";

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
				<div className="text-body-secondary">
					On iPhone, tap Share &gt; Add to Home Screen, then turn them on from
					the app on your home screen.
				</div>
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
			{pushError !== undefined || pushPermission === "denied" ? (
				<div className="text-danger mt-1">
					{pushError ??
						"Notifications are blocked for this site in your browser's settings."}
				</div>
			) : null}
		</div>
	);
};
