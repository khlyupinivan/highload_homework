from events import Event, new_event_id, now_iso

ev = Event(new_event_id(), "user-000001", "add_to_cart", 1, now_iso(),
           {"product_id": "SKU-1", "price": 100.0, "poison": False})
ev.validate()
assert Event.from_bytes(ev.to_bytes()) == ev
assert not ev.is_poison
print("events.py OK:", ev.to_json())

# негативные проверки
for bad in (
    lambda: Event("not-a-uuid", "u1", "page_view", 1, now_iso()).validate(),
    lambda: Event(new_event_id(), "u1", "unknown", 1, now_iso()).validate(),
    lambda: Event(new_event_id(), "u1", "page_view", 0, now_iso()).validate(),
    lambda: Event(new_event_id(), "", "page_view", 1, now_iso()).validate(),
):
    try:
        bad()
        raise SystemExit("ожидалась ошибка валидации, но её нет")
    except ValueError:
        pass
print("негативные проверки OK")