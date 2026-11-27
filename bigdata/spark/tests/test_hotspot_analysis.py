from common.schemas import activity_category, grid_identifier

def test_negative_coordinate_grid_cell_is_stable():
    assert grid_identifier(-0.1,-0.1)==(-1.0,-1.0,"-1.000000:-1.000000")

def test_relative_activity_tiers_are_transparent_and_ordered():
    assert activity_category(0.1)=="LOW ACTIVITY"
    assert activity_category(0.5)=="MODERATE ACTIVITY"
    assert activity_category(0.9)=="HIGH ACTIVITY"
