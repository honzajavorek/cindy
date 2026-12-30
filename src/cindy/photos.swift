// Talks to Apple Photos, and does nothing else. Prints one JSON object per line,
// and exits with an error if anything unexpected happens.
//
// Favorites and their entire bursts are excluded from list and lookup.
//
//   list S    {"id", "taken", "changed", "burst" (its ID, or null), "slow_motion",
//             "resources": [{"index", "kind", "name", "size" (or null)}]} of each
//             item taken S seconds since 1970 or later, and of all shots of a burst
//             with any such one. Last {"audio", "undeletable", "older", "newest" (or
//             null)}: counts of the items left out and of the older ones, and
//             when the newest of all but the left out ones was taken
//   lookup    reads IDs, one per line, prints the same as list of each of those
//             items which are there, and of all shots of their bursts
//   download  reads {"id", "index", "name", "kind", "size", "path", "rendered"}
//             lines, prints {"id", "index", "rendered", "result": "done" | "failed" |
//             "no space", "reason" (only if failed)} of each as it finishes, so in
//             any order. Downloads 4 at once, renderings one at a time. After "no
//             space", starts no more, and prints it last, once the others finish.
//             Files which failed may stay incomplete. A rendered one is the slow
//             motion version of the video, exported as QuickTime
//   trash     reads IDs, one per line, prints {"result": "done" | "declined"}.
//             A burst with its cover among them needs all its shots among them
//
// Any command prints only {"result": "refused"} if it has no access to Photos.
import AVFoundation
import Foundation
import Photos

// Free space which must be left on both disks
let margin = 1_000_000_000
let checkEvery = 64_000_000
let silenceLimit: TimeInterval = 120
// Files downloaded at once. More of them aren't faster
let parallel = 4

struct Job: Decodable {
    let id: String
    let index: Int
    let name: String
    let kind: Int
    let size: Int
    let path: String
    let rendered: Bool
}

enum Outcome: Equatable {
    case done
    case failed(String)
    case noSpace
}

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}

func emit(_ object: [String: Any]) {
    do {
        var line = try JSONSerialization.data(
            withJSONObject: object, options: [.sortedKeys, .withoutEscapingSlashes])
        line.append(0x0A)
        // Unlike print(), doesn't keep lines in a buffer
        try FileHandle.standardOutput.write(contentsOf: line)
    } catch {
        fail("can't print: \(error)")
    }
}

func readLines() -> [String] {
    var lines: [String] = []
    while let line = readLine() {
        lines.append(line)
    }
    return lines
}

func checkAccess() {
    var status = PHPhotoLibrary.authorizationStatus(for: .readWrite)
    if status == .notDetermined {
        let answered = DispatchSemaphore(value: 0)
        PHPhotoLibrary.requestAuthorization(for: .readWrite) { answer in
            status = answer
            answered.signal()
        }
        answered.wait()
    }
    if status != .authorized {
        emit(["result": "refused"])
        exit(0)
    }
}

func libraryDisk() -> String {
    // Not in the public headers
    let selector = NSSelectorFromString("photoLibraryURL")
    let library = PHPhotoLibrary.shared()
    guard library.responds(to: selector),
        let url = library.perform(selector)?.takeUnretainedValue() as? URL
    else {
        fail("can't find the Photos library")
    }
    do {
        guard let disk = try url.resourceValues(forKeys: [.volumeURLKey]).volume else {
            fail("can't find the disk of the Photos library")
        }
        return disk.path
    } catch {
        fail("can't find the disk of the Photos library: \(error)")
    }
}

func freeSpace(_ path: String) -> Int {
    do {
        let attributes = try FileManager.default.attributesOfFileSystem(forPath: path)
        guard let free = attributes[.systemFreeSize] as? Int else {
            fail("unknown free space of \(path)")
        }
        return free
    } catch {
        fail("unknown free space of \(path): \(error)")
    }
}

func fetchOptions() -> PHFetchOptions {
    let options = PHFetchOptions()
    options.includeAssetSourceTypes = .typeUserLibrary
    options.includeAllBurstAssets = true
    return options
}

func assets<T>(_ result: PHFetchResult<T>) -> [T] {
    return (0..<result.count).map { result.object(at: $0) }
}

let dateFormat = Date.ISO8601FormatStyle(includingFractionalSeconds: true)

enum Handling {
    case pull, audio, undeletable
}

func handling(_ asset: PHAsset) -> Handling {
    switch asset.mediaType {
    case .image, .video:
        return asset.canPerform(.delete) ? .pull : .undeletable
    case .audio:
        return .audio
    default:
        fail("unknown media type \(asset.mediaType.rawValue)")
    }
}

func dateTaken(_ asset: PHAsset) -> Date {
    guard let taken = asset.creationDate else {
        fail("an item without a date")
    }
    return taken
}

// Reading the files of an item is slow, so only do it for the ones needed
func emitItem(_ asset: PHAsset) {
    guard let changed = asset.modificationDate else {
        fail("an item without a date")
    }
    let resources = PHAssetResource.assetResources(for: asset).enumerated().map {
        index, resource -> [String: Any] in
        [
            "index": index,
            "kind": resource.type.rawValue,
            "name": resource.filename ?? "",
            "size": resource.dataSize as Any? ?? NSNull(),
        ]
    }
    emit([
        "id": asset.localIdentifier,
        "taken": dateFormat.format(dateTaken(asset)),
        "changed": dateFormat.format(changed),
        "burst": asset.burstIdentifier as Any? ?? NSNull(),
        "slow_motion": asset.mediaSubtypes.contains(.videoHighFrameRate),
        "resources": resources,
    ])
}

func list(since: Date) {
    var audio = 0
    var undeletable = 0
    var older = 0
    var newest: Date?
    var found: [(asset: PHAsset, taken: Date)] = []
    let library = assets(PHAsset.fetchAssets(with: fetchOptions()))
    let protected = favoriteBursts(library)
    for asset in library {
        switch handling(asset) {
        case .pull:
            let taken = dateTaken(asset)
            newest = max(newest ?? taken, taken)
            if !isProtected(asset, in: protected) {
                found.append((asset, taken))
            }
        case .audio:
            audio += 1
        case .undeletable:
            undeletable += 1
        }
    }
    let bursts = Set(found.filter { $0.taken >= since }.compactMap { $0.asset.burstIdentifier })
    for (asset, taken) in found {
        if taken >= since || asset.burstIdentifier.map(bursts.contains) == true {
            emitItem(asset)
        } else {
            older += 1
        }
    }
    emit([
        "audio": audio,
        "undeletable": undeletable,
        "older": older,
        "newest": newest.map { dateFormat.format($0) } as Any? ?? NSNull(),
    ])
}

func favoriteBursts(_ items: [PHAsset]) -> Set<String> {
    Set(items.lazy.filter { $0.isFavorite }.compactMap { $0.burstIdentifier })
}

func isProtected(_ asset: PHAsset, in bursts: Set<String>) -> Bool {
    asset.isFavorite || asset.burstIdentifier.map(bursts.contains) == true
}

func lookUp() {
    let found = assets(
        PHAsset.fetchAssets(withLocalIdentifiers: readLines(), options: fetchOptions()))
    let shots = Set(found.compactMap { $0.burstIdentifier }).flatMap {
        assets(PHAsset.fetchAssets(withBurstIdentifier: $0, options: fetchOptions()))
    }
    let items = found + shots
    let protected = favoriteBursts(items)
    var seen: Set<String> = []
    for asset in items where seen.insert(asset.localIdentifier).inserted {
        if isProtected(asset, in: protected) { continue }
        // Fetching by ID may find hidden items, which stay where they are
        if handling(asset) == .pull && !asset.isHidden {
            emitItem(asset)
        }
    }
}

/// What the files being downloaded at once share: the space they still need, when
/// any of them was last heard from, and the printing of results
final class Downloads: @unchecked Sendable {
    let slots = DispatchSemaphore(value: parallel)
    let running = DispatchGroup()

    private let lock = NSLock()
    // Bytes still to come to both disks, by paths of the files
    private var toCome: [String: (directory: Int, library: Int)] = [:]
    private var heard = Date()
    // The first one which ran out of space
    private var full: Job?

    var isFull: Bool { lock.withLock { full != nil } }
    var lastHeard: Date { lock.withLock { heard } }
    var expected: (directory: Int, library: Int) {
        lock.withLock {
            toCome.values.reduce((0, 0)) { ($0.0 + $1.directory, $0.1 + $1.library) }
        }
    }

    func expect(_ path: String, directory: Int, library: Int) {
        lock.withLock { toCome[path] = (directory, library) }
    }

    func hear() {
        lock.withLock { heard = Date() }
    }

    func report(_ job: Job, _ outcome: Outcome) {
        lock.withLock {
            toCome[job.path] = nil
            var line = resultLine(job)
            switch outcome {
            case .done:
                line["result"] = "done"
            case .failed(let reason):
                line["result"] = "failed"
                line["reason"] = reason
            case .noSpace:
                full = full ?? job
                return
            }
            emit(line)
        }
    }

    /// Waits for the running ones, then says if there wasn't enough space
    func finish() {
        running.wait()
        if let full {
            var line = resultLine(full)
            line["result"] = "no space"
            emit(line)
        }
    }

    private func resultLine(_ job: Job) -> [String: Any] {
        return ["id": job.id, "index": job.index, "rendered": job.rendered]
    }
}

/// One file being downloaded. PhotoKit calls back on its own queue, hence the lock
final class Transfer: @unchecked Sendable {
    private let size: Int
    private let file: Int32
    private let path: String
    private let directory: String
    private let library: String
    private let downloads: Downloads

    private let lock = NSLock()
    private let finished = DispatchSemaphore(value: 0)
    private var outcome: Outcome?
    private var received = 0
    // Bytes PhotoKit says it has, possibly before it gives any of them
    private var fetched = 0
    private var checkedAt = 0
    private var heard = Date()
    // Until then the request may be waiting behind the others
    private var started = false

    init(job: Job, file: Int32, directory: String, library: String, downloads: Downloads) {
        self.size = job.size
        self.path = job.path
        self.file = file
        self.directory = directory
        self.library = library
        self.downloads = downloads
    }

    func run(_ resource: PHAssetResource) -> Outcome {
        let options = PHAssetResourceRequestOptions()
        options.isNetworkAccessAllowed = true
        options.progressHandler = { self.progress($0) }
        let manager = PHAssetResourceManager.default()
        let request = manager.requestData(
            for: resource, options: options,
            dataReceivedHandler: { self.write($0) },
            completionHandler: { self.complete($0) })
        while finished.wait(timeout: .now() + 1) == .timedOut {
            lock.withLock {
                let last = started ? heard : max(heard, downloads.lastHeard)
                if Date().timeIntervalSince(last) > silenceLimit {
                    end(.failed("no data for 2 minutes"))
                } else {
                    checkSpace()
                }
            }
        }
        // Once there's an outcome, late callbacks don't touch the file
        let result = lock.withLock { outcome! }
        if result != .done {
            manager.cancelDataRequest(request)
        }
        return result
    }

    private func end(_ result: Outcome) {
        if outcome == nil {
            outcome = result
            finished.signal()
        }
    }

    private func checkSpace() {
        if outcome != nil {
            return
        }
        if freeSpace(directory) - (size - received) <= margin
            || freeSpace(library) - (size - max(received, fetched)) <= margin
        {
            end(.noSpace)
        }
        checkedAt = received + fetched
    }

    private func checkSpaceIfDue() {
        // Their sum grows with either, even if one runs far ahead of the other
        if received + fetched - checkedAt >= checkEvery {
            checkSpace()
        }
    }

    private func hear() {
        started = true
        heard = Date()
        downloads.hear()
        downloads.expect(
            path, directory: size - received, library: size - max(received, fetched))
        checkSpaceIfDue()
    }

    private func progress(_ fraction: Double) {
        lock.withLock {
            let bytes = Int(fraction * Double(size))
            if outcome == nil && bytes > fetched {
                fetched = bytes
                hear()
            }
        }
    }

    private func write(_ data: Data) {
        lock.withLock {
            if outcome != nil {
                return
            }
            data.withUnsafeBytes { (buffer: UnsafeRawBufferPointer) in
                var written = 0
                while written < buffer.count {
                    let count = Darwin.write(
                        file, buffer.baseAddress! + written, buffer.count - written)
                    if count < 0 {
                        end(errno == ENOSPC ? .noSpace : .failed(systemError("write")))
                        return
                    }
                    written += count
                }
            }
            received += data.count
            hear()
        }
    }

    private func complete(_ error: Error?) {
        lock.withLock {
            if outcome != nil {
                return
            }
            if let error {
                end(.failed(error.localizedDescription))
            } else if received != size {
                end(.failed("got \(received) of \(size) bytes"))
            } else if fcntl(file, F_FULLFSYNC) != 0 {
                end(.failed(systemError("sync")))
            } else {
                end(.done)
            }
        }
    }
}

func systemError(_ action: String) -> String {
    return "can't \(action): \(String(cString: strerror(errno)))"
}

/// The slow motion version being exported. PhotoKit calls back on the main thread or
/// its own queues, so the main thread has to run its loop, not wait on a semaphore
final class Export: @unchecked Sendable {
    private let path: String
    private let directory: String
    private let library: String
    private let downloads: Downloads

    private let lock = NSLock()
    private var outcome: Outcome?
    private var export: Task<Void, Never>?
    // Of the download from iCloud, and then of the export
    private var downloaded = 0.0
    private var exported = 0.0
    private var heard = Date()
    // Until then the request may be waiting behind the downloads
    private var started = false

    init(path: String, directory: String, library: String, downloads: Downloads) {
        self.path = path
        self.directory = directory
        self.library = library
        self.downloads = downloads
    }

    func run(_ asset: PHAsset) -> Outcome {
        let options = PHVideoRequestOptions()
        options.version = .current
        options.deliveryMode = .highQualityFormat
        options.isNetworkAccessAllowed = true
        options.progressHandler = { fraction, _, _, _ in
            self.lock.withLock {
                if fraction > self.downloaded {
                    self.downloaded = fraction
                    self.hear()
                }
            }
        }
        let manager = PHImageManager.default()
        // Asking for passthrough gives this preset anyway
        let request = manager.requestExportSession(
            forVideo: asset, options: options, exportPreset: AVAssetExportPresetHighestQuality,
            resultHandler: { session, info in self.start(session, info) })
        while true {
            RunLoop.current.run(mode: .default, before: Date().addingTimeInterval(0.1))
            let result = lock.withLock { () -> Outcome? in
                check()
                return outcome
            }
            if let result {
                if result != .done {
                    manager.cancelImageRequest(request)
                    lock.withLock { export?.cancel() }
                }
                return result
            }
        }
    }

    private func end(_ result: Outcome) {
        if outcome == nil {
            outcome = result
        }
    }

    private func hear() {
        started = true
        heard = Date()
    }

    private func check() {
        // The size isn't known, so leave room for what comes before the next check, and
        // for what's still to come of the files being downloaded
        let expected = downloads.expected
        let last = started ? heard : max(heard, downloads.lastHeard)
        if freeSpace(directory) - expected.directory <= margin + checkEvery
            || freeSpace(library) - expected.library <= margin + checkEvery
        {
            end(.noSpace)
        } else if Date().timeIntervalSince(last) > silenceLimit {
            end(.failed("no data for 2 minutes"))
        }
    }

    private func start(_ made: AVAssetExportSession?, _ info: [AnyHashable: Any]?) {
        lock.withLock {
            if outcome != nil {
                return
            }
            guard let made else {
                let error = info?[PHImageErrorKey] as? Error
                end(.failed(error?.localizedDescription ?? "can't export the slow motion"))
                return
            }
            hear()
            nonisolated(unsafe) let session = made
            export = Task.detached { await self.write(session) }
        }
    }

    private func write(_ session: AVAssetExportSession) async {
        let progress = Task.detached {
            for await state in session.states(updateInterval: 0.5) {
                if case .exporting(let done) = state {
                    self.advance(done.fractionCompleted)
                }
            }
        }
        defer { progress.cancel() }
        do {
            // Never overwrites, it fails if there's a file
            try await session.export(to: URL(fileURLWithPath: path), as: .mov)
            complete(nil)
        } catch {
            complete(error)
        }
    }

    private func advance(_ fraction: Double) {
        lock.withLock {
            if fraction > exported {
                exported = fraction
                hear()
            }
        }
    }

    private func complete(_ error: Error?) {
        lock.withLock {
            if outcome != nil {
                return
            }
            if let error {
                end(.failed(error.localizedDescription))
                return
            }
            let file = open(path, O_RDONLY)
            if file < 0 {
                end(.failed(systemError("open the file")))
                return
            }
            if lseek(file, 0, SEEK_END) <= 0 {
                end(.failed("the export is empty"))
            } else if fcntl(file, F_FULLFSYNC) != 0 {
                end(.failed(systemError("sync")))
            } else {
                end(.done)
            }
            close(file)
        }
    }
}

func parent(_ path: String) -> String {
    return URL(fileURLWithPath: path).deletingLastPathComponent().path
}

/// Tells whether the file fits next to what's still to come of the others, and if so,
/// counts it among them. The size of a rendering is only an estimate, and it has its
/// own checks
func claim(_ job: Job, library: String, downloads: Downloads) -> Bool {
    let expected = downloads.expected
    if freeSpace(parent(job.path)) - expected.directory - job.size <= margin
        || freeSpace(library) - expected.library - job.size <= margin
    {
        return false
    }
    if !job.rendered {
        downloads.expect(job.path, directory: job.size, library: job.size)
    }
    return true
}

func download(_ job: Job, library: String, downloads: Downloads) -> Outcome {
    let found = PHAsset.fetchAssets(withLocalIdentifiers: [job.id], options: fetchOptions())
    guard let asset = found.firstObject else {
        return .failed("no longer in the library")
    }
    guard !asset.isFavorite else {
        return .failed("now a favorite")
    }
    return downloadResource(job, from: asset, library: library, downloads: downloads)
}

func downloadResource(_ job: Job, from asset: PHAsset, library: String, downloads: Downloads)
    -> Outcome
{
    let resources = PHAssetResource.assetResources(for: asset)
    guard resources.indices.contains(job.index) else {
        return .failed("the file changed in the library")
    }
    let resource = resources[job.index]
    guard resource.type.rawValue == job.kind, resource.filename == job.name,
        resource.dataSize == job.size
    else {
        return .failed("the file changed in the library")
    }
    let directory = parent(job.path)
    if job.rendered {
        let export = Export(
            path: job.path, directory: directory, library: library, downloads: downloads)
        return export.run(asset)
    }
    // Never overwrites
    let file = open(job.path, O_WRONLY | O_CREAT | O_EXCL, 0o644)
    if file < 0 {
        return errno == ENOSPC ? .noSpace : .failed(systemError("create the file"))
    }
    let transfer = Transfer(
        job: job, file: file, directory: directory, library: library, downloads: downloads)
    let outcome = transfer.run(resource)
    if close(file) != 0 && outcome == .done {
        return .failed(systemError("close"))
    }
    return outcome
}

func downloadAll() {
    let jobs: [Job] = readLines().map { line in
        do {
            return try JSONDecoder().decode(Job.self, from: Data(line.utf8))
        } catch {
            fail("unreadable job: \(error)")
        }
    }
    let library = libraryDisk()
    let downloads = Downloads()
    for job in jobs {
        // Renderings run one at a time here, as they need the main run loop
        if !job.rendered {
            downloads.slots.wait()
        }
        let fits = !downloads.isFull && claim(job, library: library, downloads: downloads)
        if !fits || job.rendered {
            if !job.rendered {
                downloads.slots.signal()
            }
            if !fits {
                downloads.report(job, .noSpace)
                break
            }
            downloads.report(job, download(job, library: library, downloads: downloads))
            continue
        }
        DispatchQueue.global().async(group: downloads.running) {
            downloads.report(job, download(job, library: library, downloads: downloads))
            downloads.slots.signal()
        }
    }
    downloads.finish()
}

func trash() {
    let ids = readLines()
    if ids.isEmpty || Set(ids).count != ids.count {
        fail("no IDs, or some of them twice")
    }
    let found = PHAsset.fetchAssets(withLocalIdentifiers: ids, options: fetchOptions())
    if found.count != ids.count {
        fail("found only \(found.count) of \(ids.count) items")
    }
    if assets(found).contains(where: { $0.isFavorite }) {
        fail("some items are now favorites")
    }
    if !assets(found).allSatisfy({ $0.canPerform(.delete) }) {
        fail("some items can't be deleted")
    }
    // Trashing the cover of a burst trashes all its shots. Passing them too would
    // make macOS count them twice in its confirmation
    let requested = Set(ids)
    let covered = Set(assets(found).filter { $0.representsBurst }.compactMap { $0.burstIdentifier })
    for burst in covered {
        let shots = assets(PHAsset.fetchAssets(withBurstIdentifier: burst, options: fetchOptions()))
        if shots.contains(where: { $0.isFavorite }) {
            fail("a burst now contains a favorite")
        }
        if !shots.allSatisfy({ requested.contains($0.localIdentifier) }) {
            fail("not all shots of a burst are to be trashed")
        }
    }
    let targets = assets(found).filter {
        $0.representsBurst || $0.burstIdentifier.map(covered.contains) != true
    }
    moveToRecentlyDeleted(targets)
}

func moveToRecentlyDeleted(_ targets: [PHAsset]) {
    do {
        // macOS asks the user, and moves the items to Recently Deleted
        try PHPhotoLibrary.shared().performChangesAndWait {
            PHAssetChangeRequest.deleteAssets(targets as NSArray)
        }
        emit(["result": "done"])
    } catch PHPhotosError.userCancelled {
        emit(["result": "declined"])
    } catch {
        fail("can't trash: \(error)")
    }
}

func parseCommand(_ arguments: [String]) -> () -> Void {
    switch (arguments.first, arguments.dropFirst().first, arguments.count) {
    case ("list", let since?, 2):
        guard let seconds = Double(since) else {
            fail("unreadable date: \(since)")
        }
        return { list(since: Date(timeIntervalSince1970: seconds)) }
    case ("lookup", nil, 1):
        return lookUp
    case ("download", nil, 1):
        return downloadAll
    case ("trash", nil, 1):
        return trash
    default:
        fail("expected one of: list SECONDS, lookup, download, trash")
    }
}

let command = parseCommand(Array(CommandLine.arguments.dropFirst()))
checkAccess()
command()
