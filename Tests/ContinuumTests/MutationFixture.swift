import Continuum

func writeValue<Value: Sendable>(_ value: Availability<Value>) -> MutationPlan<Value> {
    .update { _ in value }
}

enum ItemEdit<ID: Hashable & Sendable, Item: Sendable>: Sendable {
    case put(Item)
    case delete(ID)
}

func editItems<ID, Item>(_ edit: ItemEdit<ID, Item>) -> MutationPlan<IdentifiedArray<ID, Item>> {
    .update { items in
        var items = items
        switch edit {
        case .put(let item): items.updateOrAppend(item)
        case .delete(let id): items.remove(id: id)
        }
        return .available(items)
    }
}
