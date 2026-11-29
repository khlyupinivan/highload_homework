USERS_TOTAL, POD_COUNT = 1000, 3
u = [f"user-{i:06d}" for i in range(USERS_TOTAL) if i % POD_COUNT == 0]
print("pod0:", u[:3], "...", len(u))

allu = []
for p in range(POD_COUNT):
    allu += [i for i in range(USERS_TOTAL) if i % POD_COUNT == p]
assert sorted(allu) == list(range(USERS_TOTAL))
print("разбиение корректно, покрыто:", len(allu))