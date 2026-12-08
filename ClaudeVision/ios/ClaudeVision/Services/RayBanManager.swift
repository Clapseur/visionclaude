import Foundation
import Combine
import UIKit
import Vision
import MWDATCore
import MWDATCamera

@MainActor
class RayBanManager: NSObject, ObservableObject, FrameSource {

    // MARK: - FrameSource Protocol

    @Published var latestFrame: Data?
    /// Published copy, throttled: drives SwiftUI state, not the preview.
    @Published var latestImage: UIImage?
    /// Every decoded frame, un-published. The camera preview pulls this from a
    /// CADisplayLink, so SwiftUI does not re-render 30x/second for nothing.
    var currentFrameImage: UIImage?
    @Published private(set) var isRunning: Bool = false
    @Published private(set) var connectionStatus: FrameSourceStatus = .disconnected
    @Published var frameCount: Int = 0

    let sourceType: FrameSourceType = .rayBan

    // MARK: - State

    @Published var glassesName: String = "Not Connected"
    @Published var hasActiveDevice: Bool = false
    @Published var registrationState: String = "unregistered"
    @Published var isRegistered: Bool = false

    // DAT SDK
    private var streamSession: StreamSession?
    private var deviceSelector: AutoDeviceSelector?
    private var stateToken: AnyListenerToken?
    private var frameToken: AnyListenerToken?
    private var errorToken: AnyListenerToken?
    private var photoToken: AnyListenerToken?
    private var deviceMonitorTask: Task<Void, Never>?
    private var registrationTask: Task<Void, Never>?

    private var frameInterval: TimeInterval = 1.0
    private var jpegQuality: CGFloat = 0.5
    private var lastCaptureTime: Date = .distantPast

    // MARK: - Configuration

    func configure(frameInterval: TimeInterval = 1.0, jpegQuality: CGFloat = 0.5) {
        self.frameInterval = frameInterval
        self.jpegQuality = jpegQuality
    }

    // MARK: - Registration (MUST complete before streaming)

    func startMonitoringRegistration() {
        let wearables = Wearables.shared
        registrationTask = Task { @MainActor in
            for await state in wearables.registrationStateStream() {
                switch state {
                case .registered:
                    self.registrationState = "registered"
                    self.isRegistered = true
                    print("[RayBan] Registration complete")
                case .registering:
                    self.registrationState = "registering"
                    print("[RayBan] Registration in progress...")
                case .available, .unavailable:
                    self.registrationState = "unregistered"
                    self.isRegistered = false
                    print("[RayBan] Not registered")
                @unknown default:
                    break
                }
            }
        }

        // Check current state
        let currentState = wearables.registrationState
        switch currentState {
        case .registered:
            isRegistered = true
            registrationState = "registered"
        case .registering:
            registrationState = "registering"
        case .available, .unavailable:
            registrationState = "unregistered"
        @unknown default:
            break
        }
    }

    func register() async {
        guard !isRegistered else {
            print("[RayBan] Already registered")
            return
        }

        do {
            print("[RayBan] Starting registration with Meta AI...")
            connectionStatus = .connecting
            try await Wearables.shared.startRegistration()
        } catch {
            print("[RayBan] Registration error: \(error)")
            connectionStatus = .error("Registration failed: \(error.localizedDescription)")
        }
    }

    // MARK: - FrameSource Implementation

    func start() throws {
        guard !isRunning else { return }

        // Re-check registration state directly from SDK
        let currentState = Wearables.shared.registrationState
        if currentState == .registered {
            isRegistered = true
            registrationState = "registered"
        }

        guard isRegistered else {
            print("[RayBan] Not registered (state: \(currentState)) — starting registration first")
            connectionStatus = .error("Tap 'Connect Glasses' in Settings to register with Meta AI first")
            Task { await register() }
            return
        }

        connectionStatus = .connecting
        print("[RayBan] Starting stream session...")

        let wearables = Wearables.shared
        let selector = AutoDeviceSelector(wearables: wearables)
        self.deviceSelector = selector

        // HEVC, not raw. 720p30 raw is tens of MB/s and cannot cross Wi-Fi —
        // that is exactly why the preview froze frame to frame. hvc1 is a few
        // MB/s at the same resolution and frame rate.
        let config = StreamSessionConfig(
            videoCodec: .hvc1,
            resolution: .high,
            frameRate: 30
        )
        let session = StreamSession(streamSessionConfig: config, deviceSelector: selector)
        self.streamSession = session

        // Monitor device availability
        deviceMonitorTask = Task { @MainActor in
            for await device in selector.activeDeviceStream() {
                self.hasActiveDevice = device != nil
                if device != nil {
                    self.glassesName = "Ray-Ban Meta"
                    print("[RayBan] Device active")
                } else {
                    self.glassesName = "No Device"
                    print("[RayBan] No active device")
                }
            }
        }

        // State changes
        stateToken = session.statePublisher.listen { [weak self] (state: StreamSessionState) in
            Task { @MainActor [weak self] in
                guard let self else { return }
                print("[RayBan] State: \(state)")
                switch state {
                case .streaming:
                    self.isRunning = true
                    self.connectionStatus = .connected
                case .stopped:
                    self.isRunning = false
                    self.connectionStatus = .disconnected
                case .waitingForDevice:
                    self.connectionStatus = .connecting
                case .starting:
                    self.connectionStatus = .connecting
                case .stopping:
                    self.connectionStatus = .connecting
                case .paused:
                    self.connectionStatus = .connecting
                @unknown default:
                    break
                }
            }
        }

        // Video frames
        frameToken = session.videoFramePublisher.listen { [weak self] (videoFrame: VideoFrame) in
            // Decode off the main thread. makeUIImage() at 30 fps on @MainActor
            // is the second half of the stutter: every frame queued behind
            // SwiftUI's re-render.
            guard let uiImage = videoFrame.makeUIImage() else { return }
            let now = Date()

            Task { @MainActor [weak self] in
                guard let self else { return }

                // Preview: every frame for the UIImageView, every 4th for SwiftUI
                self.currentFrameImage = uiImage
                self.frameCount += 1
                if self.frameCount % 4 == 0 { self.latestImage = uiImage }

                // Throttle JPEG for Claude
                guard now.timeIntervalSince(self.lastCaptureTime) >= self.frameInterval else { return }
                self.lastCaptureTime = now
                let quality = self.jpegQuality

                Task.detached(priority: .utility) {
                    if let jpegData = uiImage.jpegData(compressionQuality: quality) {
                        await MainActor.run { [weak self] in
                            self?.latestFrame = jpegData
                        }
                        print("[RayBan] Captured JPEG frame (\(jpegData.count) bytes)")
                    }
                }
            }
        }

        // Errors
        errorToken = session.errorPublisher.listen { [weak self] (error: StreamSessionError) in
            Task { @MainActor [weak self] in
                guard let self else { return }
                let msg = self.formatError(error)
                print("[RayBan] Error: \(msg)")
                self.connectionStatus = .error(msg)
            }
        }

        // Request camera permission THEN start (matches VisionClaw pattern)
        Task {
            do {
                let wearables = Wearables.shared
                print("[RayBan] Checking camera permission...")
                let status = try await wearables.checkPermissionStatus(.camera)
                print("[RayBan] Camera permission status: \(status)")
                if status == .granted {
                    print("[RayBan] Camera permission already granted — starting session")
                    await session.start()
                    print("[RayBan] Session start() returned, state: \(session.state)")
                    return
                }

                print("[RayBan] Requesting camera permission (will open Meta AI)...")
                let result = try await wearables.requestPermission(.camera)
                print("[RayBan] Permission result: \(result)")
                if result == .granted {
                    print("[RayBan] Camera permission granted — starting session")
                    await session.start()
                    print("[RayBan] Session start() returned, state: \(session.state)")
                } else {
                    print("[RayBan] Camera permission denied by user")
                    self.connectionStatus = .error("Camera permission denied. Grant in Meta AI app.")
                }
            } catch {
                print("[RayBan] Permission error: \(error)")
                // Try starting anyway — Developer Mode may bypass permissions
                print("[RayBan] Attempting session start despite permission error...")
                await session.start()
                print("[RayBan] Fallback session start() returned, state: \(session.state)")
            }
        }
    }

    func stop() {
        Task { await streamSession?.stop() }
        stateToken = nil
        frameToken = nil
        errorToken = nil
        deviceMonitorTask?.cancel()
        deviceMonitorTask = nil
        streamSession = nil
        deviceSelector = nil
        isRunning = false
        connectionStatus = .disconnected
        latestFrame = nil
        latestImage = nil
        glassesName = "Not Connected"
        hasActiveDevice = false
    }

    func consumeFrame() -> Data? {
        return latestFrame
    }

    /// Full-resolution still straight off the glasses camera.
    /// A 720p video frame is fine for "what am I looking at", useless for small
    /// text or a QR code across the room; the still sensor is many times sharper.
    func captureStillJPEG(timeout: TimeInterval = 5.0) async -> Data? {
        guard let session = streamSession else { return nil }

        return await withCheckedContinuation { (cont: CheckedContinuation<Data?, Never>) in
            let once = OnceGate()

            photoToken = session.photoDataPublisher.listen { (photo: PhotoData) in
                guard once.claim() else { return }
                var data = photo.data
                if photo.format == .heic, let img = UIImage(data: photo.data),
                   let jpeg = img.jpegData(compressionQuality: 0.95) {
                    data = jpeg
                }
                print("[RayBan] Still captured (\(data.count / 1024) KB)")
                cont.resume(returning: data)
            }

            let asked = session.capturePhoto(format: .jpeg)
            print("[RayBan] capturePhoto requested: \(asked)")
            if !asked, once.claim() {
                cont.resume(returning: nil)
            }

            DispatchQueue.main.asyncAfter(deadline: .now() + timeout) {
                if once.claim() {
                    print("[RayBan] Still timed out after \(timeout)s")
                    cont.resume(returning: nil)
                }
            }
        }
    }

    /// On-device barcode/QR decode from the captured image (Vision, no network,
    /// no model). Works even when the code is too small for the vision model.
    func detectBarcode(in imageData: Data) -> String? {
        guard let img = UIImage(data: imageData), let cg = img.cgImage else { return nil }
        let request = VNDetectBarcodesRequest()
        let handler = VNImageRequestHandler(cgImage: cg, orientation: .up, options: [:])
        do {
            try handler.perform([request])
            for case let obs as VNBarcodeObservation in (request.results ?? []) {
                if let payload = obs.payloadStringValue, !payload.isEmpty { return payload }
            }
        } catch {
            print("[RayBan] barcode detect failed: \(error)")
        }
        return nil
    }

    func cleanup() {
        stop()
        registrationTask?.cancel()
        registrationTask = nil
    }

    // MARK: - Error Formatting

    private func formatError(_ error: StreamSessionError) -> String {
        switch error {
        case .deviceNotFound: return "Glasses not found. Power on and open hinges."
        case .deviceNotConnected: return "Glasses disconnected. Check Bluetooth."
        case .permissionDenied: return "Camera permission denied. Grant in Meta AI app Settings."
        case .hingesClosed: return "Open the glasses hinges to stream."
        case .thermalCritical: return "Glasses overheating. Streaming paused."
        case .timeout: return "Connection timed out. Try again."
        case .videoStreamingError: return "Video stream failed. Restart app."
        case .internalError: return "Internal SDK error. Restart app."
        @unknown default: return "Unknown glasses error."
        }
    }
}

/// One-shot gate: exactly one of {publisher callback, timeout, immediate failure}
/// gets to resume the continuation.
final class OnceGate {
    private var done = false
    private let lock = NSLock()

    func claim() -> Bool {
        lock.lock()
        defer { lock.unlock() }
        if done { return false }
        done = true
        return true
    }
}
