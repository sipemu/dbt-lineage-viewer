select * from opt_lotsize_objectives_by('{{ ref("opt_lot_demand") }}', '{{ ref("opt_lot_items") }}', '{{ ref("opt_lot_usage") }}', '{{ ref("opt_lot_capacity") }}', '{{ ref("opt_lot_bom") }}')
