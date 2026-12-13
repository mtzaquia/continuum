import XCTest

final class SampleAppUITests: XCTestCase {
    @MainActor
    func testCatalogLoadsAndPaginates() {
        let app = XCUIApplication()
        app.launch()

        XCTAssertTrue(app.staticTexts["product.1"].waitForExistence(timeout: 3))
        app.buttons["catalog.load-next"].tap()
        XCTAssertTrue(app.staticTexts["product.5"].waitForExistence(timeout: 3))
    }

    @MainActor
    func testFailedPageCanRetryWithoutASnapshotError() {
        let app = XCUIApplication()
        app.launch()

        let next = app.buttons["catalog.load-next"]
        XCTAssertTrue(next.waitForExistence(timeout: 3))
        app.buttons["catalog.fail-next"].tap()
        next.tap()
        XCTAssertTrue(app.staticTexts["Page request failed"].waitForExistence(timeout: 3))
        XCTAssertTrue(app.staticTexts["product.1"].exists)
        XCTAssertFalse(app.staticTexts["Snapshot preserved"].exists)
        XCTAssertFalse(app.staticTexts["product.5"].exists)

        next.tap()
        XCTAssertTrue(app.staticTexts["product.5"].waitForExistence(timeout: 3))
    }

    @MainActor
    func testEachRecommendationPartitionCanLoad() {
        let app = XCUIApplication()
        app.launch()

        XCTAssertTrue(app.buttons["recommendations.load"].waitForExistence(timeout: 3))
        app.buttons["recommendations.load"].tap()
        XCTAssertTrue(app.staticTexts["product.20"].waitForExistence(timeout: 3))
    }
}
