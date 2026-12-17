# Atlas execution coordinator

[routing-and-intake](routing-and-intake) is the integration seam for the existing Atlas execution coordinator. Atlas authorizes attempts, pins routes, and verifies observations before applying exit criteria and emitting a logical job outcome. Integrate the code into the coordinator's own transaction and persistence layer.
