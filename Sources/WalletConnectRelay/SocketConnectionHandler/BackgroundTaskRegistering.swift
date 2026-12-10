import Foundation
#if os(iOS)
import UIKit
#endif

protocol BackgroundTaskRegistering {
    func register(name: String, completion: @escaping () -> Void)
}

class BackgroundTaskRegistrar: BackgroundTaskRegistering {
#if os(iOS)
    private var backgroundTaskID: UIBackgroundTaskIdentifier = .invalid
#endif

    func register(name: String, completion: @escaping () -> Void) {
#if os(iOS)
        invalidateIfNeeded()
        // iOS can fire the expiration handler after the registrar is freed: `unowned` crashed
        // there (upstream f6f633ec). deinit ends the task, so a freed registrar leaves none running.
        backgroundTaskID = UIApplication.shared.beginBackgroundTask(withName: name) { [weak self] in
            guard let self else { return }
            UIApplication.shared.endBackgroundTask(backgroundTaskID)
            backgroundTaskID = .invalid
            completion()
        }
#endif
    }

    deinit {
        invalidateIfNeeded()
    }

    private func invalidateIfNeeded() {
#if os(iOS)
        if backgroundTaskID != .invalid {
            UIApplication.shared.endBackgroundTask(backgroundTaskID)
            backgroundTaskID = .invalid
        }
#endif
    }
}
