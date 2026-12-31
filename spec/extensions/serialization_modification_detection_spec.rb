# frozen_string_literal: true
require_relative "spec_helper"
require 'yaml'

describe "serialization_modification_detection plugin" do
  before do
    @c = Class.new(Sequel::Model(:items))
    @c.class_eval do
      columns :id, :h
      plugin :serialization, :yaml, :h
      plugin :serialization_modification_detection
    end
    @o1 = @c.new(:h=>{})
    @o2 = @c.load(:id=>1, :h=>"--- {}\n\n")
    @o3 = @c.new
    @o4 = @c.load(:id=>1, :h=>nil)
    DB.reset
  end
  
  it "should not detect columns that haven't been changed" do
    @o1.changed_columns.must_equal []
    @o1.h.must_equal({})
    @o1.h[1] = 2
    @o1.h.clear
    @o1.changed_columns.must_equal []

    @o2.changed_columns.must_equal []
    @o2.h.must_equal({})
    @o2.h[1] = 2
    @o2.h.clear
    @o2.changed_columns.must_equal []
  end
  
  it "should detect columns that have been changed" do
    @o1.changed_columns.must_equal []
    @o1.h.must_equal({})
    @o1.h[1] = 2
    @o1.changed_columns.must_equal [:h]

    @o2.changed_columns.must_equal []
    @o2.h.must_equal({})
    @o2.h[1] = 2
    @o2.changed_columns.must_equal [:h]

    @o3.changed_columns.must_equal []
    @o3.h.must_be_nil
    @o3.h = {}
    @o3.changed_columns.must_equal [:h]

    @o4.changed_columns.must_equal []
    @o4.h.must_be_nil
    @o4.h = {}
    @o4.changed_columns.must_equal [:h]
  end
  
  it "should report correct changed_columns after saving" do
    @o1.h[1] = 2
    @o1.save
    @o1.changed_columns.must_equal []

    @o2.h[1] = 2
    @o2.save_changes
    @o2.changed_columns.must_equal []

    @o3.h = {1=>2}
    @o3.save
    @o3.changed_columns.must_equal []

    @o4.h = {1=>2}
    @o4.save
    @o4.changed_columns.must_equal []
  end

  it "should detect in-place modifications after saving" do
    @o1.h[1] = 2
    @o1.save
    @o1.h[3] = 4
    @o1.changed_columns.must_equal [:h]

    @o2.h[1] = 2
    @o2.save_changes
    DB.sqls
    @o2.h[3] = 4
    @o2.changed_columns.must_equal [:h]
    @o2.save_changes
    DB.sqls.must_equal ["UPDATE items SET h = '#{YAML.dump(1=>2, 3=>4)}' WHERE (id = 1)"]

    db = Sequel.mock(:fetch=>{:id=>1, :h=>"--- {}\n"}, :numrows=>1, :autoid=>10)
    def db.schema(*) [[:id, {:primary_key=>true}], [:h, {:type=>:string}]] end
    def db.supports_schema_parsing?() true end
    c = Class.new(Sequel::Model(db[:items])) do
      plugin :serialization, :yaml, :h
      plugin :serialization_modification_detection
    end
    o = c.create(:h=>{})
    o.h[1] = 2
    o.changed_columns.must_equal [:h]
    db.sqls
    o.save_changes
    db.sqls.must_equal ["UPDATE items SET h = '#{YAML.dump(1=>2)}' WHERE (id = 10)"]

    o = c.load(:id=>1, :h=>YAML.dump(1=>{2=>3}))
    o.h[1][2] = 4
    o.save_changes
    o.h[1][2] = 5
    o.changed_columns.must_equal [:h]
  end

  it "should detect in-place modifications after saving and duplicating" do
    @o2.h[1] = 2
    @o2.save
    @o2.changed_columns.must_equal []
    o = @o2.dup
    o.changed_columns.must_equal []
    @o2.h[3] = 4
    @o2.changed_columns.must_equal [:h]
    o.changed_columns.must_equal [:h]
  end

  it "should detect in-place modifications after saving and freezing" do
    @o2.h[1] = 2
    @o2.save
    @o2.freeze
    @o2.h[3] = 4
    @o2.changed_columns.must_equal [:h]
  end

  it "should clear cached original deserialized values when refreshing" do
    db = Sequel.mock(:fetch=>{:id=>1, :h=>YAML.dump(9=>9)}, :numrows=>1)
    def db.schema(*) [[:id, {:primary_key=>true}], [:h, {:type=>:string}]] end
    def db.supports_schema_parsing?() true end
    c = Class.new(Sequel::Model(db[:items])) do
      plugin :serialization, :yaml, :h
      plugin :serialization_modification_detection
    end
    o = c.load(:id=>1, :h=>"--- {}\n")
    o.h[1] = 2
    o.changed_columns.must_equal [:h]
    o.refresh
    o.h.must_equal(9=>9)
    o.changed_columns.must_equal []
    o.h[1] = 2
    o.changed_columns.must_equal [:h]
  end

  it "should save when no columns have been deserialized" do
    @o2.save(columns: :id)
    @o2.changed_columns.must_equal []
  end

  it "should work with frozen objects" do
    @o1.changed_columns.must_equal []
    @o1.h.must_equal({})
    @o1.freeze.must_be_same_as @o1
    @o1.h[1] = 2
    @o1.changed_columns.must_equal [:h]
  end

  it "should work with frozen objects when checking changed_columns during validation" do
    @c.send(:define_method, :validate){changed_columns}
    @o1.h[1] = 2
    @o1.freeze
    @o1.changed_columns.must_equal [:h]
  end

  it "should work with duplicating objects" do
    @o2.changed_columns.must_equal []
    o = @o2.dup
    @o2.h.must_equal({})
    @o2.h[1] = 2
    @o2.changed_columns.must_equal [:h]
    o.changed_columns.must_equal []
  end

  it "should work with duplicating objects after modifying them" do
    @o2.changed_columns.must_equal []
    @o2.h.must_equal({})
    @o2.h[1] = 2
    @o2.changed_columns.must_equal [:h]
    o = @o2.dup
    o.changed_columns.must_equal [:h]
  end
end
