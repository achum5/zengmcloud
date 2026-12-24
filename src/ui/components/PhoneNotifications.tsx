import { useEffect, useState } from "react";
import {
	enablePushNotifications,
	getPushPermission,
	pushConfigured,
	pushSupported,
	restorePushNotifications,
} from "../util/pushNotifications.ts";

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
		<div className="mt-4">
			<div>
				<h2 className="fs-4">Phone notifications</h2>
				<p className="text-body-secondary">
					Push alerts to your phone when the app is closed.
				</p>

				{!pushConfigured() ? (
					<div className="alert alert-warning mb-0">
						Push notifications aren't set up on the server yet. See{" "}
						<code>docs/PUSH_NOTIFICATIONS_SETUP.md</code>.
					</div>
				) : !pushSupport ? (
					<div className="alert alert-warning mb-0">
						This browser can't do push notifications. On iPhone, tap{" "}
						<b>Share → Add to Home Screen</b>, then open ZenGM from the new icon
						and come back here.
					</div>
				) : pushPermission === "granted" ? (
					<div className="d-flex flex-wrap align-items-center gap-2">
						<span className="text-success">
							Notifications are on for this device.
						</span>
						<button
							className="btn btn-sm btn-outline-secondary"
							disabled={pushBusy}
							onClick={enablePush}
							title="Not getting them? Register this device again"
						>
							{pushBusy
								? "Re-registering…"
								: pushRedone
									? "Re-registered"
									: "Re-register"}
						</button>
					</div>
				) : (
					<>
						<button
							className="btn btn-primary"
							disabled={pushBusy}
							onClick={enablePush}
						>
							{pushBusy ? "Enabling…" : "Enable phone notifications"}
						</button>
						{pushPermission === "denied" ? (
							<div className="form-text">
								Notifications are blocked for this site. Enable them in your
								browser settings, then try again.
							</div>
						) : null}
					</>
				)}

				{pushError ? (
					<div className="alert alert-danger mt-3 mb-0">{pushError}</div>
				) : null}
			</div>
		</div>
	);
};
