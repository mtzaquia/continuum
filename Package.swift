// swift-tools-version: 6.3
// The swift-tools-version declares the minimum version of Swift required to build this package.

import PackageDescription

let swiftSettings: [SwiftSetting] = [
    .enableUpcomingFeature("NonisolatedNonsendingByDefault"),
    .enableUpcomingFeature("InferIsolatedConformances"),
]

let testSwiftSettings: [SwiftSetting] = [
    .defaultIsolation(MainActor.self),
] + swiftSettings

let package = Package(
    name: "Continuum",
    platforms: [.iOS(.v17), .macOS(.v14)],
    products: [
        .library(
            name: "Continuum",
            targets: ["Continuum"]
        ),
    ],
    dependencies: [
        .package(url: "https://github.com/pointfreeco/swift-identified-collections", from: "1.1.1"),
    ],
    targets: [
        .target(
            name: "Continuum",
            dependencies: [
                .product(name: "IdentifiedCollections", package: "swift-identified-collections"),
            ],
            swiftSettings: swiftSettings
        ),
        .testTarget(
            name: "ContinuumTests",
            dependencies: ["Continuum"],
            swiftSettings: testSwiftSettings
        ),
    ],
    swiftLanguageModes: [.v6]
)
