import Foundation
struct PHAsset {
    let localIdentifier: String
    let isFavorite: Bool
    let burstIdentifier: String?
    let isHidden = false
    var representsBurst: Bool { localIdentifier == "cover" }
    enum Operation { case delete }
    func canPerform(_ operation: Operation) -> Bool { true }
    static func fetchAssets(withLocalIdentifiers ids: [String],
                            options: Bool) -> [PHAsset] {
        fetchAssets(with: options).filter { ids.contains($0.localIdentifier) }
    }
    static func fetchAssets(withBurstIdentifier id: String,
                            options: Bool) -> [PHAsset] {
        fetchAssets(with: options).filter { $0.burstIdentifier == id }
    }
    static func fetchAssets(with: Bool) -> [PHAsset] {
        [PHAsset(localIdentifier: "video", isFavorite: true, burstIdentifier: nil),
         PHAsset(localIdentifier: "cover", isFavorite: false, burstIdentifier: "b"),
         PHAsset(localIdentifier: "shot", isFavorite: true, burstIdentifier: "b"),
         PHAsset(localIdentifier: "photo", isFavorite: false, burstIdentifier: nil)]
    }
}
func readLines() -> [String] { Array(CommandLine.arguments.dropFirst(2)) }
func fail(_ message: String) -> Never { print(message); exit(1) }
extension Array where Element == PHAsset {
    var firstObject: PHAsset? { first }
}
struct Job { let id: String }
struct Downloads {}
enum Outcome { case failed(String) }
enum Handling { case pull, audio, undeletable }
func handling(_ asset: PHAsset) -> Handling { .pull }
func fetchOptions() -> Bool { true }
func assets(_ items: [PHAsset]) -> [PHAsset] { items }
func dateTaken(_ asset: PHAsset) -> Date {
    Date(timeIntervalSince1970: asset.localIdentifier == "shot" ? 0 : 100)
}
let dateFormat = Date.ISO8601FormatStyle()
func emitItem(_ asset: PHAsset) { print(asset.localIdentifier) }
func emit(_ summary: [String: Any]) { print(summary["older"] as! Int) }
func downloadResource(_ job: Job, from asset: PHAsset, library: String, downloads: Downloads)
    -> Outcome
{
    fatalError("started reading resources")
}
func moveToRecentlyDeleted(_ targets: [PHAsset]) {
    fatalError("started deleting")
}
