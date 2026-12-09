select * from opt_transport_objectives_by('{{ ref("opt_supply") }}', '{{ ref("opt_demand") }}', '{{ ref("opt_lanes") }}')
